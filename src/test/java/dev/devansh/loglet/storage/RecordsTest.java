package dev.devansh.loglet.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RecordsTest {

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("a record survives a round trip with its key, value and offset intact")
    void roundTrip() {
        byte[] key = utf8("user-42");
        byte[] value = utf8("hello loglet");
        ByteBuffer buf = ByteBuffer.allocate(Records.sizeOf(key, value));

        Records.write(buf, 7L, 1234L, key, value);
        assertEquals(0, buf.remaining(), "sizeOf must predict the encoded size exactly");

        buf.flip();
        Records.Record record = Records.read(buf);
        assertEquals(7L, record.offset());
        assertEquals(1234L, record.timestampMs());
        assertArrayEquals(key, record.key());
        assertArrayEquals(value, record.value());
        assertEquals(0, buf.remaining());
    }

    @Test
    @DisplayName("a null key is preserved as null, not as an empty array")
    void nullKey() {
        byte[] value = utf8("v");
        ByteBuffer buf = ByteBuffer.allocate(Records.sizeOf(null, value));
        Records.write(buf, 0L, 1L, null, value);
        buf.flip();
        assertNull(Records.read(buf).key());
    }

    @Test
    @DisplayName("readAll decodes a batch and stops cleanly at a partial trailing record")
    void partialTrailingRecordIsIgnored() {
        byte[] value = utf8("0123456789");
        int one = Records.sizeOf(null, value);
        ByteBuffer buf = ByteBuffer.allocate(one * 3);
        for (int i = 0; i < 3; i++) {
            Records.write(buf, i, 1L, null, value);
        }
        buf.flip();
        // Cut the last record in half, exactly as a maxBytes-limited fetch would.
        buf.limit(one * 2 + one / 2);

        List<Records.Record> records = Records.readAll(buf);
        assertEquals(2, records.size());
        assertEquals(0L, records.get(0).offset());
        assertEquals(1L, records.get(1).offset());
    }

    @Test
    @DisplayName("a buffer holding fewer bytes than the record promises reads as null, not garbage")
    void truncatedRecordReadsAsNull() {
        byte[] value = utf8("some payload");
        ByteBuffer buf = ByteBuffer.allocate(Records.sizeOf(null, value));
        Records.write(buf, 0L, 1L, null, value);
        buf.flip();
        buf.limit(buf.limit() - 3);

        int positionBefore = buf.position();
        assertNull(Records.read(buf));
        assertEquals(positionBefore, buf.position(), "a failed read must not consume anything");
    }

    @Test
    @DisplayName("a single flipped bit in the payload is caught by the checksum")
    void corruptionIsDetected() {
        byte[] value = utf8("the quick brown fox");
        ByteBuffer buf = ByteBuffer.allocate(Records.sizeOf(null, value));
        Records.write(buf, 0L, 1L, null, value);

        int lastByte = buf.position() - 1;
        buf.put(lastByte, (byte) (buf.get(lastByte) ^ 0x01));
        buf.flip();

        assertThrows(Records.CorruptRecordException.class, () -> Records.read(buf));
    }

    @Test
    @DisplayName("an implausible length prefix is rejected instead of allocating from it")
    void absurdLengthIsRejected() {
        ByteBuffer buf = ByteBuffer.allocate(64);
        buf.putInt(Integer.MAX_VALUE);
        buf.flip();
        assertThrows(Records.CorruptRecordException.class, () -> Records.read(buf));
    }

    @Test
    @DisplayName("a record whose inner lengths disagree with its outer length is corrupt even if its CRC matches")
    void inconsistentLengthsAreCorrupt() {
        byte[] value = utf8("abcdef");
        ByteBuffer buf = ByteBuffer.allocate(Records.sizeOf(null, value));
        Records.write(buf, 0L, 1L, null, value);
        int valueLengthAt = Records.PREFIX_BYTES + 8 + 8 + 4;
        buf.putInt(valueLengthAt, value.length + 1000);
        rewriteCrc(buf);
        buf.flip();
        assertThrows(Records.CorruptRecordException.class, () -> Records.read(buf));

        ByteBuffer negativeKey = ByteBuffer.allocate(Records.sizeOf(null, value));
        Records.write(negativeKey, 0L, 1L, null, value);
        negativeKey.putInt(Records.PREFIX_BYTES + 16, -7);
        rewriteCrc(negativeKey);
        negativeKey.flip();
        assertThrows(Records.CorruptRecordException.class, () -> Records.read(negativeKey));
    }

    @Test
    @DisplayName("the writer refuses a record the reader would refuse to read back")
    void oversizedRecordIsRefused() {
        byte[] value = new byte[Records.MAX_RECORD_BYTES];
        assertThrows(Records.RecordTooLargeException.class, () -> Records.checkWritable(null, value));
    }

    private static void rewriteCrc(ByteBuffer buf) {
        java.util.zip.CRC32C crc = new java.util.zip.CRC32C();
        ByteBuffer body = buf.duplicate();
        body.position(Records.PREFIX_BYTES).limit(buf.position());
        crc.update(body);
        buf.putInt(4, (int) crc.getValue());
    }
}
