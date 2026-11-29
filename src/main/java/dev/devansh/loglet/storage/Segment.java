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
 */
public final class Segment implements AutoCloseable {

    private static final String LOG_SUFFIX = ".log";
    private static final String INDEX_SUFFIX = ".index";
    private static final int INDEX_ENTRY_BYTES = 8;

    private final long baseOffset;
    private final File logFile;
    private final File indexFile;
    private final FileChannel logChannel;
    private final FileChannel indexChannel;
    private final int indexIntervalBytes;

    /** In-memory mirror of the sparse index, kept sorted by construction. */
    private int[] indexOffsets = new int[64];
    private int[] indexPositions = new int[64];
    private int indexCount;

    private long size;
    private long nextOffset;
    private long bytesSinceIndexEntry;

    public Segment(File directory, long baseOffset, int indexIntervalBytes) throws IOException {
        this.baseOffset = baseOffset;
        this.indexIntervalBytes = indexIntervalBytes;
        this.logFile = new File(directory, fileName(baseOffset) + LOG_SUFFIX);
        this.indexFile = new File(directory, fileName(baseOffset) + INDEX_SUFFIX);

        this.logChannel = new RandomAccessFile(logFile, "rw").getChannel();
        this.indexChannel = new RandomAccessFile(indexFile, "rw").getChannel();

        this.size = logChannel.size();
        this.nextOffset = baseOffset;
        loadIndex();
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

    // ---- writing --------------------------------------------------------

    /**
     * Append an encoded record batch. The caller has already assigned offsets, so
     * this is a pure sequential write — the reason a log-structured broker can
     * saturate a disk while a B-tree store cannot.
     *
     * @param batch  encoded records, position..limit
     * @param firstOffset offset of the first record in the batch
     * @param recordCount number of records in the batch
     */
    public void append(ByteBuffer batch, long firstOffset, int recordCount) throws IOException {
        if (firstOffset != nextOffset) {
            throw new IllegalArgumentException(
                    "non-contiguous append: expected " + nextOffset + " got " + firstOffset);
        }
        int startPosition = (int) size;
        int written = 0;
        while (batch.hasRemaining()) {
            written += logChannel.write(batch, size + written);
        }

        if (bytesSinceIndexEntry >= indexIntervalBytes || indexCount == 0) {
            addIndexEntry((int) (firstOffset - baseOffset), startPosition);
            bytesSinceIndexEntry = 0;
        }
        bytesSinceIndexEntry += written;
        size += written;
        nextOffset += recordCount;
    }

    private void addIndexEntry(int relativeOffset, int position) throws IOException {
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

        ByteBuffer entry = ByteBuffer.allocate(INDEX_ENTRY_BYTES);
        entry.putInt(relativeOffset).putInt(position).flip();
        long at = (long) (indexCount - 1) * INDEX_ENTRY_BYTES;
        while (entry.hasRemaining()) {
            at += indexChannel.write(entry, at);
        }
    }

    /** Force data (not metadata) to the physical device. */
    public void flush() throws IOException {
        logChannel.force(false);
    }

    // ---- reading --------------------------------------------------------

    /**
     * File position at which to begin scanning for {@code offset}: the position of
     * the newest indexed record whose offset is not greater than the target.
     * Binary search over the sparse index, then the caller scans forward.
     */
    public int scanStartFor(long offset) {
        int target = (int) (offset - baseOffset);
        int low = 0;
        int high = indexCount - 1;
        int best = 0;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            if (indexOffsets[mid] <= target) {
                best = indexPositions[mid];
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
     * reading only record headers.
     */
    public long positionOf(long offset) throws IOException {
        if (offset < baseOffset || offset >= nextOffset) {
            return -1;
        }
        long position = scanStartFor(offset);
        ByteBuffer header = ByteBuffer.allocate(16);
        while (position < size) {
            header.clear();
            int read = logChannel.read(header, position);
            if (read < 16) {
                return -1;
            }
            header.flip();
            int length = header.getInt();
            header.getInt();                       // crc, not needed to navigate
            long recordOffset = header.getLong();
            if (recordOffset == offset) {
                return position;
            }
            if (recordOffset > offset) {
                return -1;                         // should not happen: offsets ascend
            }
            position += 4L + length;
        }
        return -1;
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

    // ---- startup --------------------------------------------------------

    private void loadIndex() throws IOException {
        long entries = indexChannel.size() / INDEX_ENTRY_BYTES;
        if (entries == 0) {
            return;
        }
        ByteBuffer buf = ByteBuffer.allocate((int) Math.min(entries, Integer.MAX_VALUE / INDEX_ENTRY_BYTES)
                * INDEX_ENTRY_BYTES);
        indexChannel.read(buf, 0);
        buf.flip();
        while (buf.remaining() >= INDEX_ENTRY_BYTES) {
            int relativeOffset = buf.getInt();
            int position = buf.getInt();
            if (position >= size) {
                break;                             // index ran ahead of a truncated log
            }
            if (indexCount == indexOffsets.length) {
                int[] a = new int[indexCount * 2];
                int[] b = new int[indexCount * 2];
                System.arraycopy(indexOffsets, 0, a, 0, indexCount);
                System.arraycopy(indexPositions, 0, b, 0, indexCount);
                indexOffsets = a;
                indexPositions = b;
            }
            indexOffsets[indexCount] = relativeOffset;
            indexPositions[indexCount] = position;
            indexCount++;
        }
    }

    /**
     * Validate this segment and truncate a torn tail.
     *
     * <p>A crash mid-append leaves a partial record: the length prefix promises
     * more bytes than the file holds, or the checksum fails. Neither is
     * recoverable and neither may be served, so recovery walks the whole segment
     * and truncates at the first record that does not verify. Everything before
     * it was durably written and is kept.
     *
     * <p>This is the difference between "the process died" and "we lost data",
     * and it is why every record carries its own checksum rather than one
     * checksum per file.
     *
     * @return the number of bytes discarded
     */
    public long recover() throws IOException {
        long validEnd = 0;
        long offset = baseOffset;
        indexCount = 0;
        indexChannel.truncate(0);
        bytesSinceIndexEntry = indexIntervalBytes;   // force an entry for the first record

        ByteBuffer buf = ByteBuffer.allocate(1 << 20);
        boolean stop = false;

        while (!stop && validEnd < size) {
            buf.clear();
            int read = logChannel.read(buf, validEnd);
            if (read <= 0) {
                break;
            }
            buf.flip();

            boolean progressed = false;
            while (true) {
                int recordStart = buf.position();
                Records.Record record;
                try {
                    record = Records.read(buf);
                } catch (Records.CorruptRecordException e) {
                    stop = true;                     // bad checksum: everything after is suspect
                    break;
                }
                if (record == null) {
                    break;                           // partial: refill from validEnd, or torn tail
                }
                if (record.offset() != offset) {
                    stop = true;                     // offsets must ascend by exactly one
                    break;
                }
                long consumed = buf.position() - recordStart;
                // validEnd is the record's own start position until we advance it.
                if (bytesSinceIndexEntry >= indexIntervalBytes) {
                    addIndexEntry((int) (offset - baseOffset), (int) validEnd);
                    bytesSinceIndexEntry = 0;
                }
                bytesSinceIndexEntry += consumed;
                validEnd += consumed;
                offset++;
                progressed = true;
            }

            if (stop || progressed) {
                continue;
            }
            // No whole record fit in the buffer. Either the record is genuinely
            // bigger than the buffer (grow once and retry) or the file ends mid-record.
            if (buf.remaining() >= 4) {
                long needed = 4L + buf.getInt(buf.position());
                if (needed > buf.capacity() && needed <= Records.MAX_RECORD_BYTES
                        && validEnd + needed <= size) {
                    buf = ByteBuffer.allocate((int) needed);
                    continue;
                }
            }
            break;                                   // torn tail
        }

        long discarded = size - validEnd;
        if (discarded > 0) {
            logChannel.truncate(validEnd);
            logChannel.force(true);
            size = validEnd;
        }
        nextOffset = offset;
        return discarded;
    }

    public void delete() throws IOException {
        close();
        if (!logFile.delete() || !indexFile.delete()) {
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
}
