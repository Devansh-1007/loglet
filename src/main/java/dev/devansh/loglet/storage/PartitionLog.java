package dev.devansh.loglet.storage;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.CRC32C;

/**
 * One partition: an ordered sequence of segments behaving as a single infinite
 * append-only log.
 *
 * <p>A partition is the unit of ordering and the unit of parallelism. Within one
 * partition every record has a unique, monotonically increasing offset, and
 * there is exactly one writer — which is what makes the design fast. There are no
 * in-place updates, no page splits and no random writes: appends land at the end
 * of one file, so the disk does sequential I/O even when many producers are
 * active.
 *
 * <p><b>Appending and syncing are separate operations.</b> {@link #append} puts
 * bytes in the page cache and returns; {@link #flush} forces them to the device
 * and advances {@link #durableOffset}. Keeping them apart is what lets the broker
 * run fsyncs on their own thread: the flush captures what to force under the
 * lock, then forces <em>without</em> it, so appends keep landing while the device
 * works, and every append that arrives during one fsync is covered by the next.
 *
 * <p><b>The recovery point.</b> After every successful flush the durable offset is
 * written to a small checkpoint file in the partition directory. On the next
 * start, everything below it is trusted and everything above it is verified, so
 * recovery costs what was written since the last fsync rather than the size of
 * the log.
 *
 * <p>Thread safety: appends, reads and retention are serialised on this object's
 * monitor. Flushes are serialised on a separate lock and hold the monitor only to
 * capture and publish state, never across an fsync.
 */
public final class PartitionLog implements AutoCloseable {

    static final String CHECKPOINT_FILE = "recovery-point";

    private final File directory;
    private final LogConfig config;
    private final TreeMap<Long, Segment> segments = new TreeMap<>();
    private final Object flushLock = new Object();
    /** Sealed by a roll but not yet forced with their index; the next flush takes them. */
    private final List<Segment> unsynced = new ArrayList<>();
    private final FileChannel checkpoint;

    private Segment active;
    private long nextOffset;
    private long recordsSinceFlush;
    /** A segment file was created since the last flush, so its directory entry needs forcing too. */
    private boolean directoryDirty;
    private long oldestUnflushedMs = -1;
    private volatile long durableOffset;
    /** Where durableOffset falls on disk: the segment and its size at that flush. */
    private Segment durableSegment;
    private long durableSegmentSize;
    private volatile IOException failure;

    public PartitionLog(File directory, LogConfig config) throws IOException {
        this.directory = directory;
        this.config = config;
        boolean created = !directory.isDirectory();
        if (created && !directory.mkdirs()) {
            throw new IOException("cannot create log directory " + directory);
        }
        if (created) {
            syncDirectory(directory.getAbsoluteFile().getParentFile());
        }
        this.checkpoint = new RandomAccessFile(new File(directory, CHECKPOINT_FILE), "rw").getChannel();
        try {
            open();
        } catch (IOException | RuntimeException e) {
            closeQuietly();
            throw e;
        }
    }

    /** A key/value pair on the way in, before the broker has assigned it an offset. */
    public record KeyValue(byte[] key, byte[] value) {
    }

    /** A byte range of one segment, ready to be sent with zero copies. */
    public record FetchSlice(Segment segment, long position, int length, long highWatermark, long logStartOffset) {
        public boolean isEmpty() {
            return length == 0;
        }
    }

    // ---- lifecycle ------------------------------------------------------

    private void open() throws IOException {
        List<Long> bases = new ArrayList<>();
        String[] names = directory.list();
        if (names != null) {
            for (String name : names) {
                if (name.endsWith(Segment.DELETED_SUFFIX)) {
                    // Expired before the last shutdown; the delete delay is over now.
                    if (!new File(directory, name).delete()) {
                        throw new IOException("cannot remove expired file " + name);
                    }
                } else if (Segment.isLogFile(name)) {
                    try {
                        bases.add(Segment.baseOffsetOf(name));
                    } catch (NumberFormatException ignored) {
                        // not one of ours
                    }
                }
            }
        }
        bases.sort(null);

        if (bases.isEmpty()) {
            active = Segment.create(directory, 0L, config.indexIntervalBytes);
            segments.put(0L, active);
            nextOffset = 0L;
            durableOffset = 0L;
            durableSegment = active;
            writeCheckpoint(0L);
            syncDirectory(directory);
            return;
        }

        long recoveryPoint = readCheckpoint();
        for (long base : bases) {
            Segment segment = Segment.open(directory, base, config.indexIntervalBytes, recoveryPoint);
            segments.put(base, segment);
        }
        active = segments.lastEntry().getValue();
        nextOffset = active.nextOffset();

        // Whatever survived recovery is in the page cache, but not necessarily on
        // the device. Nothing above the checkpoint was ever promised durable, so
        // one flush now re-establishes the invariant instead of trusting it.
        flushSegments(new ArrayList<>(segments.tailMap(lowestUnverified(recoveryPoint)).values()));
        durableOffset = nextOffset;
        durableSegment = active;
        durableSegmentSize = active.size();
        writeCheckpoint(nextOffset);
    }

    /**
     * fsync a directory, so that a file created in it survives a power cut. Forcing
     * a file's data does not, by POSIX, make its directory entry durable; a freshly
     * rolled segment could otherwise vanish whole, offsets the checkpoint already
     * called durable with it. Kafka does the same on roll. Windows cannot open a
     * directory as a channel and its file systems do not need it.
     */
    static void syncDirectory(File dir) throws IOException {
        if (dir == null || System.getProperty("os.name", "").startsWith("Windows")) {
            return;
        }
        try (FileChannel channel = FileChannel.open(dir.toPath(), StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private long lowestUnverified(long recoveryPoint) {
        Map.Entry<Long, Segment> floor = segments.floorEntry(recoveryPoint);
        return floor == null ? segments.firstKey() : floor.getKey();
    }

    private void flushSegments(List<Segment> list) throws IOException {
        for (Segment segment : list) {
            segment.flushAll();
        }
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        synchronized (flushLock) {
            synchronized (this) {
                for (Segment segment : segments.values()) {
                    try {
                        if (failure == null) {
                            segment.flushAll();
                        }
                        segment.close();
                    } catch (IOException e) {
                        if (first == null) {
                            first = e;
                        }
                    }
                }
                if (failure == null && first == null) {
                    try {
                        writeCheckpoint(nextOffset);
                        checkpoint.force(true);
                    } catch (IOException e) {
                        first = e;
                    }
                }
                segments.clear();
                unsynced.clear();
            }
            try {
                checkpoint.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }

    private void closeQuietly() {
        for (Segment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException ignored) {
                // already failing
            }
        }
        try {
            checkpoint.close();
        } catch (IOException ignored) {
            // already failing
        }
    }

    // ---- recovery point -------------------------------------------------

    /**
     * Twelve bytes, rewritten in place: the offset and its CRC32C. A torn or stale
     * checkpoint is harmless in one direction only, and that is the direction it
     * can fail in: it is written strictly after the fsync it describes, so it can
     * lag the truth (recovery then verifies a little more) but never lead it.
     */
    private void writeCheckpoint(long offset) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(12);
        buf.putLong(offset).putInt(crc(offset)).flip();
        long at = 0;
        while (buf.hasRemaining()) {
            at += checkpoint.write(buf, at);
        }
    }

    private long readCheckpoint() throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(12);
        while (buf.hasRemaining()) {
            if (checkpoint.read(buf, buf.position()) <= 0) {
                return 0L;                                 // missing: verify everything
            }
        }
        buf.flip();
        long offset = buf.getLong();
        return buf.getInt() == crc(offset) && offset >= 0 ? offset : 0L;
    }

    private static int crc(long value) {
        CRC32C crc = new CRC32C();
        crc.update(ByteBuffer.allocate(8).putLong(0, value));
        return (int) crc.getValue();
    }

    // ---- writing --------------------------------------------------------

    public LogConfig config() {
        return config;
    }

    public File directory() {
        return directory;
    }

    public synchronized long startOffset() {
        return segments.firstKey();
    }

    public synchronized long endOffset() {
        return nextOffset;
    }

    /** Every offset below this is on the device. Readable from any thread. */
    public long durableOffset() {
        return durableOffset;
    }

    /** The fsync failure that made this log read-only, or null. */
    public IOException failure() {
        return failure;
    }

    public synchronized int segmentCount() {
        return segments.size();
    }

    public synchronized long sizeInBytes() {
        long total = 0;
        for (Segment segment : segments.values()) {
            total += segment.size();
        }
        return total;
    }

    public long append(List<KeyValue> records) throws IOException {
        return append(records, System.currentTimeMillis());
    }

    /**
     * Append a batch and return the offset assigned to its first record.
     *
     * <p>The whole batch is encoded into one buffer and written with a single
     * syscall. That is the entire trick behind the throughput numbers: the
     * per-record cost is a memory copy and a CRC, while the per-<em>batch</em>
     * cost is one write. Ten thousand one-record appends and one ten-thousand-record
     * append move the same bytes; only the second one is fast.
     *
     * <p>Nothing is forced here. Whether and when this append reaches the device is
     * decided by whoever calls {@link #flush} — in the broker, the flusher thread.
     */
    public synchronized long append(List<KeyValue> records, long nowMs) throws IOException {
        if (failure != null) {
            throw new IOException("log " + directory.getName() + " is read-only after a failed fsync", failure);
        }
        if (records.isEmpty()) {
            return nextOffset;
        }

        // Validate the whole batch before touching the file: a batch is either
        // appended entirely or not at all.
        long bytes = 0;
        for (KeyValue kv : records) {
            Records.checkWritable(kv.key(), kv.value());
            bytes += Records.sizeOf(kv.key(), kv.value());
        }
        if (bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("batch of " + bytes + " bytes is too large");
        }

        maybeRoll((int) bytes, nowMs);

        long baseOffset = nextOffset;
        ByteBuffer batch = ByteBuffer.allocate((int) bytes);
        long offset = baseOffset;
        for (KeyValue kv : records) {
            Records.write(batch, offset++, nowMs, kv.key(), kv.value());
        }
        batch.flip();

        active.append(batch, baseOffset, records.size(), nowMs);
        nextOffset = active.nextOffset();

        recordsSinceFlush += records.size();
        if (oldestUnflushedMs < 0) {
            oldestUnflushedMs = nowMs;
        }
        return baseOffset;
    }

    /**
     * Roll to a fresh segment if this batch would push the active one past its
     * size limit, or the active one has been open longer than {@code segmentMs}
     * (otherwise a quiet partition never rolls and so never expires). Batches are
     * never split across segments — keeping a batch contiguous is what lets a
     * fetch answer from one file range.
     */
    private void maybeRoll(int incomingBytes, long nowMs) throws IOException {
        if (active.isEmpty()) {
            return;
        }
        boolean full = active.size() + incomingBytes > config.segmentBytes;
        boolean old = nowMs - active.firstTimestampMs() >= config.segmentMs;
        if (!full && !old) {
            return;
        }
        Segment rolled = Segment.create(directory, nextOffset, config.indexIntervalBytes);
        directoryDirty = true;
        unsynced.add(active);
        segments.put(nextOffset, rolled);
        active = rolled;
    }

    /**
     * Whether the fsync policy wants a flush now. Cheap enough to ask after every
     * append; the answer is a hint to schedule one, never a flush itself.
     */
    public synchronized boolean flushDue(long nowMs) {
        if (nextOffset == durableOffset && unsynced.isEmpty()) {
            return false;
        }
        return switch (config.fsync) {
            case ALWAYS -> true;
            case BATCH -> recordsSinceFlush >= config.flushIntervalRecords
                    || (oldestUnflushedMs >= 0 && nowMs - oldestUnflushedMs >= config.flushIntervalMs)
                    || !unsynced.isEmpty();
            case NEVER -> !unsynced.isEmpty();
        };
    }

    /**
     * Force everything appended so far to the device and return the new durable
     * offset.
     *
     * <p>The monitor is held only to capture what to force and to publish the
     * result; the fsync itself runs without it, so appends continue while the
     * device works. Those appends are not covered by this flush, and they do not
     * need to be: they are covered by the next one, which is what group commit is.
     *
     * <p>A failed fsync makes the log read-only for good. On Linux the kernel may
     * already have dropped the dirty pages it could not write and marked them
     * clean, so a retry can "succeed" without the data ever reaching the device.
     * PostgreSQL learned this in 2018; the only safe response is to stop.
     */
    public long flush() throws IOException {
        synchronized (flushLock) {
            List<Segment> sealed;
            Segment current;
            long currentSize;
            boolean newFiles;
            long target;
            synchronized (this) {
                if (failure != null) {
                    throw failure;
                }
                target = nextOffset;
                if (target == durableOffset && unsynced.isEmpty()) {
                    return target;
                }
                sealed = new ArrayList<>(unsynced);
                unsynced.clear();
                current = active;
                currentSize = active.size();
                newFiles = directoryDirty;
                directoryDirty = false;
                recordsSinceFlush = 0;
                oldestUnflushedMs = -1;
            }
            try {
                for (Segment segment : sealed) {
                    try {
                        segment.flushAll();
                    } catch (ClosedChannelException expired) {
                        // retention removed it after it was durable; nothing to force
                    }
                }
                current.flush();
                if (newFiles) {
                    syncDirectory(directory);
                }
            } catch (IOException e) {
                failure = new IOException("fsync failed; " + directory.getName() + " is read-only", e);
                throw failure;
            }
            synchronized (this) {
                durableOffset = target;
                durableSegment = current;
                durableSegmentSize = currentSize;
            }
            writeCheckpoint(target);
            return target;
        }
    }

    // ---- reading --------------------------------------------------------

    /**
     * Resolve a fetch into a byte range that can be sent with {@code transferTo}.
     *
     * <p>Returns bytes from a single segment: a fetch that reaches a segment
     * boundary comes back short and the consumer simply asks again from the next
     * offset. Serving across files would mean two transfers behind one response
     * header, and the extra state is not worth the round trip it saves.
     *
     * <p>If {@code maxBytes} would slice the first record in half the range is
     * widened to include it whole, so a consumer with a small buffer still makes
     * progress instead of spinning.
     *
     * <p>An offset in a gap — the tail of a segment that recovery had to truncate
     * — is served from the next segment that exists. Records carry their own
     * offsets, so the consumer sees the jump rather than being stuck in front of it.
     */
    public synchronized FetchSlice read(long offset, int maxBytes) throws IOException {
        long start = segments.firstKey();
        if (offset < start) {
            throw new OffsetOutOfRangeException(offset, start, nextOffset);
        }
        if (offset > nextOffset) {
            // Past the end is not "caught up": after a crash loses unflushed data, a
            // consumer can hold an offset the log no longer reaches, and new records
            // will reuse the offsets below it. Saying so lets it reset instead of
            // silently skipping them. Kafka answers the same way.
            throw new OffsetOutOfRangeException(offset, start, nextOffset);
        }
        long visibleEnd = visibleEnd();
        if (offset >= visibleEnd) {
            return new FetchSlice(active, active.size(), 0, visibleEnd, start);   // caught up
        }

        Segment segment = segments.floorEntry(offset).getValue();
        long position;
        if (offset >= segment.nextOffset()) {
            // A gap left by recovery: skip to the next segment holding records.
            do {
                Map.Entry<Long, Segment> next = segments.higherEntry(segment.baseOffset());
                if (next == null) {
                    throw new OffsetOutOfRangeException(offset, start, nextOffset);
                }
                segment = next.getValue();
            } while (segment.isEmpty() && segment != active);
            position = 0;
            if (segment.baseOffset() >= visibleEnd || segment.isEmpty()) {
                return new FetchSlice(active, active.size(), 0, visibleEnd, start);
            }
        } else {
            position = segment.positionOf(offset);
        }
        if (position < 0) {
            throw new OffsetOutOfRangeException(offset, start, nextOffset);
        }

        long limit = segment == durableSegment && visibleEnd == durableOffset ? durableSegmentSize : segment.size();
        long available = limit - position;
        long length = Math.min(available, Math.max(0, maxBytes));

        if (length < available) {
            ByteBuffer lengthPrefix = ByteBuffer.allocate(4);
            if (segment.read(lengthPrefix, position) == 4) {
                long firstRecord = 4L + lengthPrefix.getInt(0);
                if (length < firstRecord) {
                    length = Math.min(available, firstRecord);
                }
            }
        }
        return new FetchSlice(segment, position, (int) length, visibleEnd, start);
    }

    /**
     * The end of what consumers may see. Under {@code ALWAYS} that is the durable
     * offset, not the written one. Otherwise a consumer could read a record that a
     * power cut then erases — and after recovery that offset is reassigned to a
     * different record, so the consumer has processed data that, as far as the log
     * is concerned, never existed. Kafka draws the same line with its high
     * watermark, which is the replicated offset rather than the written one; on a
     * single node, "safe from loss" means fsynced. The cost is visibility latency of
     * one group-commit round, which the flusher's wakeup keeps to one fsync.
     */
    private long visibleEnd() {
        return config.fsync == LogConfig.Fsync.ALWAYS ? durableOffset : nextOffset;
    }

    /** Convenience read that materialises records — used by tests and the CLI, not the hot path. */
    public List<Records.Record> readRecords(long offset, int maxBytes) throws IOException {
        FetchSlice slice = read(offset, maxBytes);
        if (slice.isEmpty()) {
            return new ArrayList<>();
        }
        ByteBuffer buf = ByteBuffer.allocate(slice.length());
        int read = 0;
        while (buf.hasRemaining()) {
            int n = slice.segment().read(buf, slice.position() + read);
            if (n <= 0) {
                break;
            }
            read += n;
        }
        buf.flip();
        return Records.readAll(buf);
    }

    // ---- retention ------------------------------------------------------

    /**
     * Remove the oldest sealed segments that have outlived {@code retentionMs} or
     * push the log past {@code retentionBytes}. Only a prefix is removed, only
     * durable segments are eligible, and the active segment never is.
     *
     * <p>The segments are taken out of the log and renamed, but not closed: the
     * caller deletes them after {@code fileDeleteDelayMs}, so a fetch response
     * that is still streaming one of them to a slow consumer is not cut off.
     *
     * @return the segments removed, for delayed deletion
     */
    public synchronized List<Segment> applyRetention(long nowMs) {
        List<Segment> removed = new ArrayList<>();
        long total = sizeInBytes();
        Iterator<Segment> it = segments.values().iterator();
        while (it.hasNext()) {
            Segment segment = it.next();
            if (segment == active || unsynced.contains(segment) || segment.nextOffset() > durableOffset) {
                break;
            }
            boolean expired = config.retentionMs >= 0 && segment.maxTimestampMs() >= 0
                    && nowMs - segment.maxTimestampMs() > config.retentionMs;
            boolean oversized = config.retentionBytes >= 0 && total - segment.size() >= config.retentionBytes;
            // An empty sealed segment (what recovery leaves of a file a power cut
            // emptied) has no timestamp to expire by, and must not block the rest.
            if (!expired && !oversized && !segment.isEmpty()) {
                break;
            }
            it.remove();
            total -= segment.size();
            segment.markDeleted();
            removed.add(segment);
        }
        return removed;
    }

    /**
     * Remove every sealed, durable segment that ends at or before {@code offset}.
     * Used to compact a log whose live state has been re-appended at {@code offset}.
     */
    public synchronized List<Segment> deleteSegmentsBefore(long offset) {
        List<Segment> removed = new ArrayList<>();
        Iterator<Segment> it = segments.values().iterator();
        while (it.hasNext()) {
            Segment segment = it.next();
            if (segment == active || unsynced.contains(segment)
                    || segment.nextOffset() > offset || segment.nextOffset() > durableOffset) {
                break;
            }
            it.remove();
            segment.markDeleted();
            removed.add(segment);
        }
        return removed;
    }

    /** Requested offset is outside what this log still holds. */
    public static class OffsetOutOfRangeException extends IOException {
        private static final long serialVersionUID = 1L;

        public final long logStartOffset;
        public final long logEndOffset;

        public OffsetOutOfRangeException(long requested, long start, long end) {
            super("offset " + requested + " outside [" + start + ", " + end + "]");
            this.logStartOffset = start;
            this.logEndOffset = end;
        }
    }
}
