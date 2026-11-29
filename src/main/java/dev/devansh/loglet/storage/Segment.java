package dev.devansh.loglet.storage;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;

/**
 * One segment of a partition's log: an append-only data file plus a sparse index.
 *
 * <p>Files are named after the offset of their first record, zero-padded so that
 * lexical order matches numeric order ({@code 00000000000000000000.log}). Finding
 * the segment that contains an offset is then a floor lookup on a sorted map, and
 * deleting expired data is deleting whole files rather than rewriting anything.
 *
 * <p><b>The index is deliberately sparse.</b> One entry per {@code indexIntervalBytes}
 * of log (4 KiB by default), each 8 bytes: relative offset, file position. A dense
 * index of a 1 GiB segment with 100-byte records would cost 80 MiB of memory; the
 * sparse one costs about 2 MiB and turns a lookup into "jump to the nearest
 * indexed position, then scan forward at most 4 KiB" — a scan that is sequential
 * and almost always already in the page cache.
 *
 * <p>Offsets are stored in the index <em>relative</em> to the segment's base so
 * they fit in an int, halving the index size.
 *
 * <p><b>Opening is where recovery happens</b>, and how much of the file has to be
 * read depends on how much of it is known to be durable. See {@link #open}.
 */
public final class Segment implements AutoCloseable {

    private static final String LOG_SUFFIX = ".log";
    private static final String INDEX_SUFFIX = ".index";
    static final String DELETED_SUFFIX = ".deleted";
    private static final int INDEX_ENTRY_BYTES = 8;
    /** Record header bytes needed to navigate: length, crc, offset, timestamp. */
    private static final int HEADER_BYTES = 24;
    /** Two index intervals: one positional read almost always covers a lookup. */
    private static final int SCAN_CHUNK_BYTES = 8 * 1024;

    private final long baseOffset;
    private final File directory;
    private final FileChannel logChannel;
    private final FileChannel indexChannel;
    private final int indexIntervalBytes;
    private File logFile;
    private File indexFile;

    /** In-memory mirror of the sparse index, kept sorted by construction. */
    private int[] indexOffsets = new int[64];
    private int[] indexPositions = new int[64];
    private int indexCount;

    private long size;
    private long nextOffset;
    private long bytesSinceIndexEntry;
    private long firstTimestampMs = -1;
    private long maxTimestampMs = -1;

    private Segment(File directory, long baseOffset, int indexIntervalBytes) throws IOException {
        this.directory = directory;
        this.baseOffset = baseOffset;
        this.indexIntervalBytes = indexIntervalBytes;
        this.logFile = new File(directory, fileName(baseOffset) + LOG_SUFFIX);
        this.indexFile = new File(directory, fileName(baseOffset) + INDEX_SUFFIX);
        this.logChannel = new RandomAccessFile(logFile, "rw").getChannel();
        try {
            this.indexChannel = new RandomAccessFile(indexFile, "rw").getChannel();
        } catch (IOException e) {
            logChannel.close();
            throw e;
        }
        this.size = logChannel.size();
        this.nextOffset = baseOffset;
    }

    /** A fresh, empty segment that the next append will start. */
    static Segment create(File directory, long baseOffset, int indexIntervalBytes) throws IOException {
        Segment segment = new Segment(directory, baseOffset, indexIntervalBytes);
        if (segment.size != 0) {
            segment.close();
            throw new IOException("segment " + segment.logFile + " already exists");
        }
        segment.indexChannel.truncate(0);
        return segment;
    }

    /**
     * Open an existing segment, verifying everything at or after {@code durableFrom}.
     *
     * <p>Data below {@code durableFrom} — the partition's recovery point — was
     * fsynced before the checkpoint that names it was written, so it is trusted:
     * the index is sanity-checked and only the records from the last index entry
     * at or below that point are read back. Everything after it may be a torn
     * write and is walked record by record with its checksum verified.
     *
     * <p>After a clean shutdown the recovery point is the end of the log, so a
     * broker holding gigabytes opens in milliseconds; after a crash the work is
     * proportional to what was written since the last fsync, not to the data held.
     * This is the same split Kafka makes with its recovery-point checkpoint.
     */
    static Segment open(File directory, long baseOffset, int indexIntervalBytes, long durableFrom)
            throws IOException {
        Segment segment = new Segment(directory, baseOffset, indexIntervalBytes);
        try {
            segment.recoverFrom(durableFrom);
            return segment;
        } catch (IOException | RuntimeException e) {
            segment.close();
            throw e;
        }
    }

    public static String fileName(long baseOffset) {
        return String.format("%020d", baseOffset);
    }

    public static boolean isLogFile(String name) {
        return name.endsWith(LOG_SUFFIX);
    }

    public static long baseOffsetOf(String logFileName) {
        return Long.parseLong(logFileName.substring(0, logFileName.length() - LOG_SUFFIX.length()));
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long size() {
        return size;
    }

    public long nextOffset() {
        return nextOffset;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /** Broker timestamp of the first record, or -1 if the segment is empty. */
    public long firstTimestampMs() {
        return firstTimestampMs;
    }

    /** Newest broker timestamp in the segment: what time-based retention compares. */
    public long maxTimestampMs() {
        return maxTimestampMs;
    }

    // ---- writing --------------------------------------------------------

    /**
     * Append an encoded record batch. The caller has already assigned offsets, so
     * this is a pure sequential write — the reason a log-structured broker can
     * saturate a disk while a B-tree store cannot.
     *
     * @param batch  encoded records, position..limit
     * @param firstOffset offset of the first record in the batch
     * @param recordCount number of records in the batch
     * @param timestampMs the broker timestamp stamped on every record of the batch
     */
    public void append(ByteBuffer batch, long firstOffset, int recordCount, long timestampMs)
            throws IOException {
        if (firstOffset != nextOffset) {
            throw new IllegalArgumentException(
                    "non-contiguous append: expected " + nextOffset + " got " + firstOffset);
        }
        ByteBuffer records = batch.duplicate();
        int written = 0;
        while (batch.hasRemaining()) {
            written += logChannel.write(batch, size + written);
        }

        // Index inside the batch too, exactly as recovery does, so a lookup in the
        // middle of a large batch scans at most one interval rather than the batch.
        int relativeOffset = (int) (firstOffset - baseOffset);
        int at = records.position();
        while (at < records.limit()) {
            int recordBytes = 4 + records.getInt(at);
            if (bytesSinceIndexEntry >= indexIntervalBytes || indexCount == 0) {
                addIndexEntry(relativeOffset, (int) (size + at - records.position()), true);
                bytesSinceIndexEntry = 0;
            }
            bytesSinceIndexEntry += recordBytes;
            relativeOffset++;
            at += recordBytes;
        }
        size += written;
        nextOffset += recordCount;
        if (firstTimestampMs < 0) {
            firstTimestampMs = timestampMs;
        }
        maxTimestampMs = Math.max(maxTimestampMs, timestampMs);
    }

    private void addIndexEntry(int relativeOffset, int position, boolean persist) throws IOException {
        if (indexCount == indexOffsets.length) {
            int[] grownOffsets = new int[indexCount * 2];
            int[] grownPositions = new int[indexCount * 2];
            System.arraycopy(indexOffsets, 0, grownOffsets, 0, indexCount);
            System.arraycopy(indexPositions, 0, grownPositions, 0, indexCount);
            indexOffsets = grownOffsets;
            indexPositions = grownPositions;
        }
        indexOffsets[indexCount] = relativeOffset;
        indexPositions[indexCount] = position;
        indexCount++;
        if (!persist) {
            return;
        }
        ByteBuffer entry = ByteBuffer.allocate(INDEX_ENTRY_BYTES);
        entry.putInt(relativeOffset).putInt(position).flip();
        long at = (long) (indexCount - 1) * INDEX_ENTRY_BYTES;
        while (entry.hasRemaining()) {
            at += indexChannel.write(entry, at);
        }
    }

    /** Force the data file (not its metadata) to the device. */
    public void flush() throws IOException {
        logChannel.force(false);
    }

    /**
     * Force data and index. Used when a segment is sealed: from then on it sits
     * below the recovery point and its index is trusted on the next start.
     */
    public void flushAll() throws IOException {
        logChannel.force(false);
        indexChannel.force(false);
    }

    // ---- reading --------------------------------------------------------

    /**
     * File position at which to begin scanning for {@code offset}: the position of
     * the newest indexed record whose offset is not greater than the target.
     * Binary search over the sparse index, then the caller scans forward.
     */
    public int scanStartFor(long offset) {
        int entry = floorEntry(offset);
        return entry < 0 ? 0 : indexPositions[entry];
    }

    private int floorEntry(long offset) {
        long target = offset - baseOffset;
        int low = 0;
        int high = indexCount - 1;
        int best = -1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            if (indexOffsets[mid] <= target) {
                best = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return best;
    }

    /**
     * Byte position of the record with exactly {@code offset}, or -1 if this
     * segment does not contain it. Scans forward from the nearest index entry,
     * reading only record headers — from one 8 KiB positional read in the common
     * case, rather than one read per record header.
     */
    public long positionOf(long offset) throws IOException {
        if (offset < baseOffset || offset >= nextOffset) {
            return -1;
        }
        long position = scanStartFor(offset);
        ByteBuffer chunk = ByteBuffer.allocate(SCAN_CHUNK_BYTES);
        long chunkStart = position;
        chunk.limit(0);
        while (position < size) {
            long relative = position - chunkStart;
            if (relative + 16 > chunk.limit()) {
                chunkStart = position;
                relative = 0;
                readAt(chunk, position);
                if (chunk.limit() < 16) {
                    return -1;
                }
            }
            int length = chunk.getInt((int) relative);
            long recordOffset = chunk.getLong((int) relative + 8);
            if (recordOffset == offset) {
                return position;
            }
            if (recordOffset > offset || length <= 0) {
                return -1;                         // should not happen: offsets ascend
            }
            position += 4L + length;
        }
        return -1;
    }

    /** Fill {@code buf} from {@code position}, never past the committed size; leaves it flipped. */
    private void readAt(ByteBuffer buf, long position) throws IOException {
        buf.clear();
        long available = size - position;
        if (available < buf.capacity()) {
            buf.limit((int) Math.max(0, available));
        }
        long at = position;
        while (buf.hasRemaining()) {
            int n = logChannel.read(buf, at);
            if (n <= 0) {
                break;
            }
            at += n;
        }
        buf.flip();
    }

    /**
     * Zero-copy send of {@code count} bytes starting at {@code position} straight
     * to a socket. The bytes never cross into the JVM heap: on Linux this is a
     * {@code sendfile(2)} syscall from the page cache to the NIC buffer.
     *
     * @return bytes actually transferred, which may be fewer than requested on a
     *     non-blocking channel — the caller must be prepared to resume.
     */
    public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
        return logChannel.transferTo(position, count, target);
    }

    /** Read raw bytes (used by recovery and by tests; the hot path uses transferTo). */
    public int read(ByteBuffer dst, long position) throws IOException {
        return logChannel.read(dst, position);
    }

    // ---- recovery -------------------------------------------------------

    private void recoverFrom(long durableFrom) throws IOException {
        int keep = -1;
        if (durableFrom > baseOffset && loadIndex()) {
            keep = floorEntry(durableFrom);
        }
        long scanFrom = 0;
        long expectedOffset = baseOffset;
        if (keep >= 0) {
            scanFrom = indexPositions[keep];
            expectedOffset = baseOffset + indexOffsets[keep];
            indexCount = keep + 1;
            bytesSinceIndexEntry = 0;              // entry `keep` already indexes scanFrom
        } else {
            indexCount = 0;
            bytesSinceIndexEntry = indexIntervalBytes;
        }
        indexChannel.truncate((long) indexCount * INDEX_ENTRY_BYTES);

        long validEnd = scan(scanFrom, expectedOffset);
        if (validEnd < size) {
            logChannel.truncate(validEnd);
            logChannel.force(true);
            size = validEnd;
        }
        if (size > 0 && firstTimestampMs < 0) {
            firstTimestampMs = readTimestampAt(0);
        }
    }

    /**
     * Load the on-disk index and check that it could possibly be right: entries
     * strictly ascending in both offset and position, inside the file, and the
     * first one at position zero. An index that fails is rebuilt from the log,
     * which is always the source of truth — a power cut can leave zeroed or
     * half-written blocks in a file that was never fsynced.
     */
    private boolean loadIndex() throws IOException {
        long bytes = indexChannel.size();
        if (bytes == 0 || bytes % INDEX_ENTRY_BYTES != 0 || bytes > Integer.MAX_VALUE) {
            return false;
        }
        ByteBuffer buf = ByteBuffer.allocate((int) bytes);
        while (buf.hasRemaining()) {
            if (indexChannel.read(buf, buf.position()) <= 0) {
                return false;
            }
        }
        buf.flip();
        indexCount = 0;
        int previousOffset = -1;
        int previousPosition = -1;
        while (buf.remaining() >= INDEX_ENTRY_BYTES) {
            int relativeOffset = buf.getInt();
            int position = buf.getInt();
            boolean first = indexCount == 0;
            if (relativeOffset <= previousOffset || position <= previousPosition || position >= size
                    || (first && (relativeOffset != 0 || position != 0))) {
                indexCount = 0;
                return false;
            }
            addIndexEntry(relativeOffset, position, false);
            previousOffset = relativeOffset;
            previousPosition = position;
        }
        return true;
    }

    /**
     * Walk records from {@code from}, verifying each checksum and that offsets
     * ascend by exactly one, extending the index as it goes.
     *
     * @return the end of the last record that verified; anything after it is a
     *     torn write or corruption and must not be served
     */
    private long scan(long from, long expectedOffset) throws IOException {
        long validEnd = from;
        long offset = expectedOffset;
        ByteBuffer buf = ByteBuffer.allocate(1 << 20);

        scanning:
        while (validEnd < size) {
            readAt(buf, validEnd);
            boolean progressed = false;
            while (true) {
                int recordStart = buf.position();
                Records.Record record;
                try {
                    record = Records.read(buf);
                } catch (Records.CorruptRecordException e) {
                    break scanning;                  // everything after a bad record is suspect
                }
                if (record == null) {
                    break;                           // partial: refill from validEnd, or torn tail
                }
                if (record.offset() != offset) {
                    break scanning;                  // offsets must ascend by exactly one
                }
                long consumed = buf.position() - recordStart;
                if (bytesSinceIndexEntry >= indexIntervalBytes) {
                    addIndexEntry((int) (offset - baseOffset), (int) validEnd, true);
                    bytesSinceIndexEntry = 0;
                }
                bytesSinceIndexEntry += consumed;
                validEnd += consumed;
                offset++;
                maxTimestampMs = Math.max(maxTimestampMs, record.timestampMs());
                progressed = true;
            }
            if (progressed) {
                continue;
            }
            // No whole record fit in the buffer. Either it is genuinely bigger than
            // the buffer (grow once and retry) or the file ends mid-record.
            if (buf.remaining() >= 4) {
                long needed = 4L + buf.getInt(buf.position());
                if (needed > buf.capacity() && needed <= 4L + Records.MAX_RECORD_BYTES
                        && validEnd + needed <= size) {
                    buf = ByteBuffer.allocate((int) needed);
                    continue;
                }
            }
            break;                                   // torn tail
        }
        nextOffset = offset;
        return validEnd;
    }

    private long readTimestampAt(long position) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        readAt(header, position);
        return header.limit() == HEADER_BYTES ? header.getLong(16) : -1;
    }

    /**
     * Validate this whole segment from its first byte, rebuilding the index and
     * truncating a torn tail. Equivalent to opening with no recovery point.
     *
     * @return the number of bytes discarded
     */
    public long recover() throws IOException {
        long before = size;
        maxTimestampMs = -1;
        recoverFrom(baseOffset);
        return before - size;
    }

    // ---- deletion -------------------------------------------------------

    /**
     * Rename the files out of the way so a restart does not load them again; the
     * channels stay open, so a fetch still being written from this segment can
     * finish. Best effort: where renaming an open file is not allowed the old
     * names are kept, and a restart before {@link #delete} simply finds the
     * segment again and expires it again.
     */
    void markDeleted() {
        File deletedLog = new File(directory, logFile.getName() + DELETED_SUFFIX);
        File deletedIndex = new File(directory, indexFile.getName() + DELETED_SUFFIX);
        if (logFile.renameTo(deletedLog)) {
            logFile = deletedLog;
        }
        if (indexFile.renameTo(deletedIndex)) {
            indexFile = deletedIndex;
        }
    }

    public void delete() throws IOException {
        close();
        boolean logGone = logFile.delete() || !logFile.exists();
        boolean indexGone = indexFile.delete() || !indexFile.exists();
        if (!logGone || !indexGone) {
            throw new IOException("could not delete segment " + baseOffset);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            logChannel.close();
        } finally {
            indexChannel.close();
        }
    }

    @Override
    public String toString() {
        return "Segment(" + directory.getName() + "/" + fileName(baseOffset) + ", offsets ["
                + baseOffset + ", " + nextOffset + "), " + size + " bytes)";
    }
}
