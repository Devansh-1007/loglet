package dev.devansh.loglet.broker;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Records;
import dev.devansh.loglet.storage.Segment;

/**
 * Where consumer groups remember how far they have read.
 *
 * <p>Rather than inventing a second storage engine for this, committed offsets
 * are written into an ordinary internal log ({@code __offsets-0}) as key/value
 * records: key {@code group|topic|partition}, value an 8-byte offset. Recovery is
 * replaying that log from the beginning with last-write-wins, which reconstructs
 * the map exactly.
 *
 * <p>This is the log-as-database idea in miniature — durability, ordering and
 * crash recovery were already solved once, so committing an offset inherits all
 * of it. The in-memory {@link HashMap} is a cache of a fold over the log, not the
 * source of truth.
 *
 * <p><b>Compaction.</b> A consumer committing every second would grow the log
 * forever, though only the latest value per key matters. {@link #compact}
 * re-appends the live map as one batch, waits for it to be durable, and then drops
 * every older segment: each key's latest value is now either in the snapshot or
 * after it, so replay from the snapshot reconstructs the same map. It is the
 * effect of Kafka's log compaction for this one log, bought with a rewrite of a
 * small live set instead of a background cleaner that merges segments.
 */
public final class OffsetStore implements AutoCloseable {

    static final String LOG_DIRECTORY = "__offsets-0";
    /** Compact once the log holds this many segments. */
    static final int COMPACT_AT_SEGMENTS = 3;

    private final PartitionLog log;
    private final Map<String, Long> committed = new HashMap<>();

    public OffsetStore(File dataDirectory) throws IOException {
        this(dataDirectory, new LogConfig().segmentBytes(8L * 1024 * 1024));
    }

    OffsetStore(File dataDirectory, LogConfig base) throws IOException {
        // Offsets are the one thing worth an fsync every time: a consumer that
        // re-reads is merely inefficient, but a broker that forgets a commit after
        // a power cut makes a consumer replay from zero. They are compacted, never
        // expired, so time and size retention are off.
        LogConfig config = base.copy().fsync(LogConfig.Fsync.ALWAYS).retentionMs(-1).retentionBytes(-1);
        this.log = new PartitionLog(new File(dataDirectory, LOG_DIRECTORY), config);
        replay();
    }

    private static String key(String group, String topic, int partition) {
        return group + "|" + topic + "|" + partition;
    }

    PartitionLog log() {
        return log;
    }

    private void replay() throws IOException {
        long offset = log.startOffset();
        long end = log.endOffset();
        while (offset < end) {
            List<Records.Record> batch = log.readRecords(offset, 1 << 20);
            if (batch.isEmpty()) {
                break;
            }
            for (Records.Record record : batch) {
                // Advance before validating: skipping a malformed record without
                // moving past it would re-fetch the same batch forever.
                offset = record.offset() + 1;
                if (record.key() == null || record.value().length != 8) {
                    continue;
                }
                String k = new String(record.key(), StandardCharsets.UTF_8);
                committed.put(k, ByteBuffer.wrap(record.value()).getLong());
            }
        }
    }

    /**
     * Append a commit. Returns the offset the log must be durable to before the
     * commit may be acknowledged; this method itself does not wait for it.
     */
    public synchronized long commit(String group, String topic, int partition, long offset)
            throws IOException {
        String key = key(group, topic, partition);
        log.append(List.of(entry(key, offset)));
        committed.put(key, offset);
        return log.endOffset();
    }

    private static PartitionLog.KeyValue entry(String key, long offset) {
        return new PartitionLog.KeyValue(key.getBytes(StandardCharsets.UTF_8),
                ByteBuffer.allocate(8).putLong(offset).array());
    }

    /** @return the committed offset, or -1 if this group has never committed here. */
    public synchronized long fetch(String group, String topic, int partition) {
        Long value = committed.get(key(group, topic, partition));
        return value == null ? -1L : value;
    }

    /**
     * Rewrite the live set and drop the history before it, if the log has grown
     * enough to be worth it. Runs off the event loop; the lock is held only while
     * the snapshot is taken and appended, never across the fsync.
     *
     * @return segments removed from the log, for the caller to delete after the
     *     file-delete delay
     */
    public List<Segment> compact() throws IOException {
        if (log.segmentCount() < COMPACT_AT_SEGMENTS) {
            return List.of();
        }
        long snapshotStart;
        synchronized (this) {
            List<PartitionLog.KeyValue> live = new ArrayList<>(committed.size());
            for (Map.Entry<String, Long> e : committed.entrySet()) {
                live.add(entry(e.getKey(), e.getValue()));
            }
            if (live.isEmpty()) {
                return List.of();
            }
            snapshotStart = log.append(live);
        }
        // The old segments may go only once the snapshot that replaces them is
        // durable; deleteSegmentsBefore also refuses anything above the durable offset.
        log.flush();
        return log.deleteSegmentsBefore(snapshotStart);
    }

    @Override
    public void close() throws IOException {
        log.close();
    }
}
