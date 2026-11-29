package dev.devansh.loglet.storage;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * One partition: an ordered sequence of segments behaving as a single infinite
 * append-only log.
 *
 * <p>A partition is the unit of ordering and the unit of parallelism. Within one
 * partition every record has a unique, gapless, monotonically increasing offset,
 * and there is exactly one writer — which is what makes the design fast. There
 * are no in-place updates, no page splits and no random writes: appends land at
 * the end of one file, so the disk does sequential I/O even when many producers
 * are active.
 *
 * <p>Thread safety: appends are serialised on this object's monitor; reads take
 * the lock only long enough to resolve a byte range, then read the file
 * positionally (never mutating channel state), so readers do not block the
 * writer. Segments are immutable once rolled, so a reader holding one cannot be
 * torn by a concurrent append.
 */
public final class PartitionLog implements AutoCloseable {

    private final File directory;
    private final LogConfig config;
    private final TreeMap<Long, Segment> segments = new TreeMap<>();

    private Segment active;
    private long nextOffset;
    private long recordsSinceFlush;

    public PartitionLog(File directory, LogConfig config) throws IOException {
        this.directory = directory;
        this.config = config;
        if (!directory.isDirectory() && !directory.mkdirs()) {
            throw new IOException("cannot create log directory " + directory);
        }
        open();
    }

    /** A key/value pair on the way in, before the broker has assigned it an offset. */
    public static final class KeyValue {
        public final byte[] key;
        public final byte[] value;

        public KeyValue(byte[] key, byte[] value) {
            this.key = key;
            this.value = value;
        }
    }

    /** A byte range of one segment, ready to be sent with zero copies. */
    public static final class FetchSlice {
        public final Segment segment;
        public final long position;
        public final int length;
        public final long highWatermark;

        FetchSlice(Segment segment, long position, int length, long highWatermark) {
            this.segment = segment;
            this.position = position;
            this.length = length;
            this.highWatermark = highWatermark;
        }

        public boolean isEmpty() {
            return length == 0;
        }
    }

    // ---- lifecycle ------------------------------------------------------

    private void open() throws IOException {
        String[] names = directory.list();
        List<Long> bases = new ArrayList<>();
        if (names != null) {
            for (String name : names) {
                if (Segment.isLogFile(name)) {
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
            active = new Segment(directory, 0L, config.indexIntervalBytes);
            segments.put(0L, active);
            nextOffset = 0L;
            return;
        }

        for (long base : bases) {
            segments.put(base, new Segment(directory, base, config.indexIntervalBytes));
        }
        // Only the last segment can have been mid-write when we died, but the
        // cheap ones are validated too: rebuilding a sparse index is fast and it
        // means a half-written index file can never mislead a read.
        for (Map.Entry<Long, Segment> entry : segments.entrySet()) {
            entry.getValue().recover();
        }
        active = segments.lastEntry().getValue();
        nextOffset = active.nextOffset();
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (Segment segment : segments.values()) {
            try {
                segment.flush();
                segment.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                }
            }
        }
        segments.clear();
        if (first != null) {
            throw first;
        }
    }

    // ---- writing --------------------------------------------------------

    public synchronized long startOffset() {
        return segments.firstKey();
    }

    public synchronized long endOffset() {
        return nextOffset;
    }

    /**
     * Append a batch and return the offset assigned to its first record.
     *
     * <p>The whole batch is encoded into one buffer and written with a single
     * syscall. That is the entire trick behind the throughput numbers: the
     * per-record cost is a memory copy and a CRC, while the per-<em>batch</em>
     * cost is one write and (depending on policy) one fsync. Ten thousand
     * one-record appends and one ten-thousand-record append move the same bytes;
     * only the second one is fast.
     */
    public synchronized long append(List<KeyValue> records) throws IOException {
        if (records.isEmpty()) {
            return nextOffset;
        }

        // Validate the whole batch before touching the file: a batch is either
        // appended entirely or not at all.
        long bytes = 0;
        for (KeyValue kv : records) {
            Records.checkWritable(kv.key, kv.value);
            bytes += Records.sizeOf(kv.key, kv.value);
        }
        if (bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("batch of " + bytes + " bytes is too large");
        }

        maybeRoll((int) bytes);

        long baseOffset = nextOffset;
        ByteBuffer batch = ByteBuffer.allocate((int) bytes);
        long now = System.currentTimeMillis();
        long offset = baseOffset;
        for (KeyValue kv : records) {
            Records.write(batch, offset++, now, kv.key, kv.value);
        }
        batch.flip();

        active.append(batch, baseOffset, records.size());
        nextOffset = active.nextOffset();

        recordsSinceFlush += records.size();
        if (config.fsync == LogConfig.Fsync.ALWAYS
                || (config.fsync == LogConfig.Fsync.BATCH
                        && recordsSinceFlush >= config.flushIntervalRecords)) {
            active.flush();
            recordsSinceFlush = 0;
        }
        return baseOffset;
    }

    /**
     * Roll to a fresh segment if this batch would push the active one past its
     * size limit. Batches are never split across segments — keeping a batch
     * contiguous is what lets a fetch answer from one file range.
     */
    private void maybeRoll(int incomingBytes) throws IOException {
        if (active.isEmpty() || active.size() + incomingBytes <= config.segmentBytes) {
            return;
        }
        active.flush();
        Segment rolled = new Segment(directory, nextOffset, config.indexIntervalBytes);
        segments.put(nextOffset, rolled);
        active = rolled;
    }

    /** Force everything written so far to the device. */
    public synchronized void flush() throws IOException {
        active.flush();
        recordsSinceFlush = 0;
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
     */
    public synchronized FetchSlice read(long offset, int maxBytes) throws IOException {
        if (offset < startOffset()) {
            throw new OffsetOutOfRangeException(offset, startOffset(), nextOffset);
        }
        if (offset >= nextOffset) {
            return new FetchSlice(active, active.size(), 0, nextOffset);   // caught up
        }

        Map.Entry<Long, Segment> entry = segments.floorEntry(offset);
        if (entry == null) {
            throw new OffsetOutOfRangeException(offset, startOffset(), nextOffset);
        }
        Segment segment = entry.getValue();
        long position = segment.positionOf(offset);
        if (position < 0) {
            throw new OffsetOutOfRangeException(offset, startOffset(), nextOffset);
        }

        long available = segment.size() - position;
        long length = Math.min(available, Math.max(0, maxBytes));

        if (length < available) {
            ByteBuffer lengthPrefix = ByteBuffer.allocate(4);
            if (segment.read(lengthPrefix, position) == 4) {
                lengthPrefix.flip();
                long firstRecord = 4L + lengthPrefix.getInt();
                if (length < firstRecord) {
                    length = Math.min(available, firstRecord);
                }
            }
        }
        return new FetchSlice(segment, position, (int) length, nextOffset);
    }

    /** Convenience read that materialises records — used by tests and the CLI, not the hot path. */
    public List<Records.Record> readRecords(long offset, int maxBytes) throws IOException {
        FetchSlice slice = read(offset, maxBytes);
        if (slice.isEmpty()) {
            return new ArrayList<>();
        }
        ByteBuffer buf = ByteBuffer.allocate(slice.length);
        int read = 0;
        while (buf.hasRemaining()) {
            int n = slice.segment.read(buf, slice.position + read);
            if (n <= 0) {
                break;
            }
            read += n;
        }
        buf.flip();
        return Records.readAll(buf);
    }

    /** Requested offset is outside what this log still holds. */
    public static class OffsetOutOfRangeException extends IOException {
        private static final long serialVersionUID = 1L;

        public OffsetOutOfRangeException(long requested, long start, long end) {
            super("offset " + requested + " outside [" + start + ", " + end + ")");
        }
    }
}
