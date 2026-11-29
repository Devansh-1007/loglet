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
 * of it for about thirty lines of code. The in-memory {@link HashMap} is a cache
 * of a fold over the log, not the source of truth.
 *
 * <p>Compaction is the obvious next step (the log grows without bound if a
 * consumer commits every second forever); it is deliberately left out and called
 * out in the README rather than half-built.
 */
public final class OffsetStore implements AutoCloseable {

    private final PartitionLog log;
    private final Map<String, Long> committed = new HashMap<>();

    public OffsetStore(File dataDirectory) throws IOException {
        LogConfig config = new LogConfig()
                .segmentBytes(8L * 1024 * 1024)
                // Offsets are the one thing worth an fsync every time: a consumer
                // that re-reads is merely inefficient, but a broker that forgets a
                // commit after a power cut makes a consumer replay from zero.
                .fsync(LogConfig.Fsync.ALWAYS);
        this.log = new PartitionLog(new File(dataDirectory, "__offsets-0"), config);
        replay();
    }

    private static String key(String group, String topic, int partition) {
        return group + "|" + topic + "|" + partition;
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

    public synchronized void commit(String group, String topic, int partition, long offset)
            throws IOException {
        byte[] k = key(group, topic, partition).getBytes(StandardCharsets.UTF_8);
        byte[] v = ByteBuffer.allocate(8).putLong(offset).array();
        List<PartitionLog.KeyValue> batch = new ArrayList<>(1);
        batch.add(new PartitionLog.KeyValue(k, v));
        log.append(batch);
        committed.put(key(group, topic, partition), offset);
    }

    /** @return the committed offset, or -1 if this group has never committed here. */
    public synchronized long fetch(String group, String topic, int partition) {
        Long value = committed.get(key(group, topic, partition));
        return value == null ? -1L : value;
    }

    @Override
    public void close() throws IOException {
        log.close();
    }
}
