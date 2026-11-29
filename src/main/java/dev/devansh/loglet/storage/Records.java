package dev.devansh.loglet.storage;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * The record format — the single most important design decision in this project.
 *
 * <p>A record on disk is byte-for-byte what a consumer receives over the socket:
 *
 * <pre>
 *   record := int32 length        // number of bytes that follow
 *             int32 crc32c        // over every byte after the crc field
 *             int64 offset        // assigned by the broker, monotonic per partition
 *             int64 timestampMs
 *             int32 keyLength     // -1 for a null key
 *             byte[] key
 *             int32 valueLength
 *             byte[] value
 * </pre>
 *
 * <p>Because the wire format and the disk format are identical, a fetch never
 * deserialises anything: the broker locates a byte range in a segment file and
 * hands it to {@code FileChannel.transferTo}, so the payload goes from the page
 * cache to the socket without ever entering the JVM heap. Any format conversion
 * on the read path would destroy that property, so there is none.
 *
 * <p>The producer sends records <em>without</em> offsets (it cannot know them);
 * the broker assigns offsets as it writes. So the produce path copies once and
 * the fetch path — the fan-out path, the one that runs N times per message —
 * copies zero times.
 *
 * <p>CRC32C rather than CRC32: it has a hardware instruction on x86-64 and
 * ARMv8, so checksumming is effectively free next to the write itself.
 */
public final class Records {

    private Records() {
    }

    /** length(4) + crc(4) */
    public static final int PREFIX_BYTES = 8;
    /** offset(8) + timestamp(8) + keyLen(4) + valueLen(4) */
    public static final int FIXED_BODY_BYTES = 24;
    /**
     * Ceiling on one record. Recovery reads a length prefix out of a possibly
     * corrupt file and would otherwise be told to allocate 2 GiB by a single
     * flipped bit, so the bound is part of the format, not a tuning knob.
     */
    public static final int MAX_RECORD_BYTES = 64 * 1024 * 1024;

    /** One decoded record. Immutable and dumb on purpose. */
    public static final class Record {
        public final long offset;
        public final long timestampMs;
        public final byte[] key;
        public final byte[] value;

        public Record(long offset, long timestampMs, byte[] key, byte[] value) {
            this.offset = offset;
            this.timestampMs = timestampMs;
            this.key = key;
            this.value = value;
        }

        @Override
        public String toString() {
            return "Record(offset=" + offset + ", valueBytes=" + (value == null ? 0 : value.length) + ")";
        }
    }

    /** Total encoded size of one record, including the length prefix. */
    public static int sizeOf(byte[] key, byte[] value) {
        return 4 + 4 + FIXED_BODY_BYTES + (key == null ? 0 : key.length) + value.length;
    }

    /**
     * Reject a record that recovery would later refuse to read back. Without this
     * check a record just over {@link #MAX_RECORD_BYTES} is written and
     * acknowledged, and the next restart treats its length prefix as corruption
     * and truncates it together with everything appended after it.
     */
    public static void checkWritable(byte[] key, byte[] value) {
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }
        long encoded = 4L + 4 + FIXED_BODY_BYTES + (key == null ? 0 : key.length) + value.length;
        if (encoded - 4 > MAX_RECORD_BYTES) {
            throw new RecordTooLargeException(encoded);
        }
    }

    /**
     * Encode one record into {@code dst} at its current position.
     *
     * <p>The CRC is computed over the encoded body after the fact rather than
     * incrementally: we write the body first, then rewind over exactly those
     * bytes to checksum them. That keeps the layout readable and costs one pass
     * over data that is already in L1.
     */
    public static void write(ByteBuffer dst, long offset, long timestampMs, byte[] key, byte[] value) {
        checkWritable(key, value);
        int bodyLength = FIXED_BODY_BYTES + (key == null ? 0 : key.length) + value.length;

        dst.putInt(4 + bodyLength);          // length: crc + body
        int crcPosition = dst.position();
        dst.putInt(0);                        // crc placeholder
        int bodyStart = dst.position();

        dst.putLong(offset);
        dst.putLong(timestampMs);
        if (key == null) {
            dst.putInt(-1);
        } else {
            dst.putInt(key.length);
            dst.put(key);
        }
        dst.putInt(value.length);
        dst.put(value);

        int end = dst.position();
        CRC32C crc = new CRC32C();
        ByteBuffer body = dst.duplicate();
        body.position(bodyStart).limit(end);
        crc.update(body);
        dst.putInt(crcPosition, (int) crc.getValue());
    }

    /**
     * Decode the record at {@code src}'s current position, advancing past it.
     *
     * @return the record, or null if the buffer holds a partial record (a torn
     *     tail write, or simply the end of a fetch response that was cut off at
     *     maxBytes — both are normal and neither is an error).
     * @throws CorruptRecordException if a complete record is present but its
     *     checksum does not match, which means the bytes on disk changed under us.
     */
    public static Record read(ByteBuffer src) {
        if (src.remaining() < 4) {
            return null;
        }
        int start = src.position();
        int length = src.getInt();
        if (length < 4 + FIXED_BODY_BYTES || length > MAX_RECORD_BYTES) {
            src.position(start);
            throw new CorruptRecordException("implausible record length " + length);
        }
        if (src.remaining() < length) {
            src.position(start);          // leave the buffer untouched for the caller
            return null;
        }

        int expectedCrc = src.getInt();
        int bodyStart = src.position();
        int bodyEnd = bodyStart + length - 4;

        CRC32C crc = new CRC32C();
        ByteBuffer body = src.duplicate();
        body.position(bodyStart).limit(bodyEnd);
        crc.update(body);
        if ((int) crc.getValue() != expectedCrc) {
            src.position(start);
            throw new CorruptRecordException("checksum mismatch at buffer position " + start);
        }

        long offset = src.getLong();
        long timestampMs = src.getLong();
        int keyLength = src.getInt();
        // The checksum proves these bytes are the ones that were written, not that
        // they describe a sane record. Check the inner lengths against the outer
        // one so a bad writer cannot turn a read into an exception or a huge array.
        int keyBytes = Math.max(0, keyLength);
        if (keyLength < -1 || keyBytes > bodyEnd - src.position() - 4) {
            src.position(start);
            throw new CorruptRecordException("key length " + keyLength + " overruns record at " + start);
        }
        byte[] key = null;
        if (keyLength >= 0) {
            key = new byte[keyLength];
            src.get(key);
        }
        int valueLength = src.getInt();
        if (valueLength != bodyEnd - src.position()) {
            src.position(start);
            throw new CorruptRecordException("value length " + valueLength + " disagrees with record at " + start);
        }
        byte[] value = new byte[valueLength];
        src.get(value);

        src.position(bodyEnd);
        return new Record(offset, timestampMs, key, value);
    }

    /** Decode every whole record in a buffer; a trailing partial record is ignored. */
    public static List<Record> readAll(ByteBuffer src) {
        List<Record> out = new ArrayList<>();
        while (true) {
            Record r = read(src);
            if (r == null) {
                return out;
            }
            out.add(r);
        }
    }

    /** Thrown when a record is too big for the format to read back. */
    public static class RecordTooLargeException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        public RecordTooLargeException(long bytes) {
            super("record of " + bytes + " bytes exceeds the " + MAX_RECORD_BYTES + "-byte limit");
        }
    }

    /** Thrown when a record's checksum does not match its contents. */
    public static class CorruptRecordException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public CorruptRecordException(String message) {
            super(message);
        }
    }
}
