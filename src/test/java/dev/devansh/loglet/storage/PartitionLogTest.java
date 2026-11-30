package dev.devansh.loglet.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartitionLogTest {

    private static List<PartitionLog.KeyValue> batch(String... values) {
        List<PartitionLog.KeyValue> records = new ArrayList<>();
        for (String value : values) {
            records.add(new PartitionLog.KeyValue(null, value.getBytes(StandardCharsets.UTF_8)));
        }
        return records;
    }

    private static List<PartitionLog.KeyValue> filler(int count, int size) {
        byte[] value = new byte[size];
        List<PartitionLog.KeyValue> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new PartitionLog.KeyValue(null, value));
        }
        return records;
    }

    @Test
    @DisplayName("offsets are assigned gaplessly and reads start exactly where asked")
    void appendAssignsContiguousOffsets(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            assertEquals(0L, log.append(batch("a", "b", "c")));
            assertEquals(3L, log.append(batch("d", "e")));
            assertEquals(5L, log.endOffset());

            List<Records.Record> all = log.readRecords(0, 1 << 20);
            assertEquals(5, all.size());
            for (int i = 0; i < 5; i++) {
                assertEquals(i, all.get(i).offset());
            }
            assertArrayEquals("d".getBytes(StandardCharsets.UTF_8),
                    log.readRecords(3, 1 << 20).get(0).value());
        }
    }

    @Test
    @DisplayName("a fetch smaller than one record still returns that record, so consumers advance")
    void tinyMaxBytesStillMakesProgress(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(batch("a fairly long value that will not fit in ten bytes"));
            List<Records.Record> records = log.readRecords(0, 10);
            assertEquals(1, records.size(), "a fetch must never return zero records forever");
        }
    }

    @Test
    @DisplayName("the log rolls to a new segment and still reads as one continuous sequence")
    void segmentRolling(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentBytes(4096).indexIntervalBytes(256);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            for (int i = 0; i < 40; i++) {
                log.append(filler(1, 256));
            }
            assertEquals(40L, log.endOffset());

            File[] logFiles = dir.listFiles((d, name) -> name.endsWith(".log"));
            assertTrue(logFiles != null && logFiles.length > 1,
                    "40 x 256B with a 4KB segment limit should have rolled");

            // Every offset is readable, including ones past a segment boundary.
            for (long offset = 0; offset < 40; offset++) {
                List<Records.Record> records = log.readRecords(offset, 1 << 20);
                assertEquals(offset, records.get(0).offset());
            }
        }
    }

    @Test
    @DisplayName("data survives a reopen, and appends continue from the right offset")
    void reopenPreservesData(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(batch("one", "two", "three"));
            log.flush();
        }
        try (PartitionLog reopened = new PartitionLog(dir, new LogConfig())) {
            assertEquals(3L, reopened.endOffset());
            assertEquals(3, reopened.readRecords(0, 1 << 20).size());
            assertEquals(3L, reopened.append(batch("four")));
        }
    }

    @Test
    @DisplayName("a torn tail write is truncated on recovery and everything before it is kept")
    void tornTailIsTruncated(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(filler(50, 64));
            log.flush();
        }

        // Simulate dying mid-append: a length prefix promising bytes that never landed.
        File segment = new File(dir, Segment.fileName(0) + ".log");
        long sizeBefore = segment.length();
        try (RandomAccessFile raf = new RandomAccessFile(segment, "rw")) {
            raf.seek(sizeBefore);
            raf.writeInt(4096);              // "a 4KB record follows"
            raf.write(new byte[16]);         // ...but only 16 bytes of it do
        }
        assertTrue(segment.length() > sizeBefore);

        try (PartitionLog recovered = new PartitionLog(dir, new LogConfig())) {
            assertEquals(50L, recovered.endOffset(), "the 50 durable records must survive");
            assertEquals(50, recovered.readRecords(0, 1 << 20).size());
            assertEquals(sizeBefore, segment.length(), "the partial record must be truncated away");
            assertEquals(50L, recovered.append(batch("after recovery")));
        }
    }

    @Test
    @DisplayName("a corrupted record and everything after it is discarded, not served")
    void corruptedRecordTruncatesTheTail(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(filler(20, 32));
            log.flush();
        }

        File segment = new File(dir, Segment.fileName(0) + ".log");
        long size = segment.length();
        try (RandomAccessFile raf = new RandomAccessFile(segment, "rw")) {
            raf.seek(size - 1);              // flip a bit inside the final record
            int b = raf.read();
            raf.seek(size - 1);
            raf.write(b ^ 0x01);
        }

        try (PartitionLog recovered = new PartitionLog(dir, new LogConfig())) {
            assertEquals(19L, recovered.endOffset(),
                    "the damaged record must be dropped rather than handed to a consumer");
            assertEquals(19, recovered.readRecords(0, 1 << 20).size());
        }
    }

    @Test
    @DisplayName("reading past the end returns nothing; reading before the start is an error")
    void offsetBounds(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(batch("a"));
            assertTrue(log.readRecords(1, 1 << 20).isEmpty(), "caught up is not an error");
            assertThrows(PartitionLog.OffsetOutOfRangeException.class, () -> log.read(-1, 1024));
            PartitionLog.OffsetOutOfRangeException past = assertThrows(
                    PartitionLog.OffsetOutOfRangeException.class, () -> log.read(5, 1024));
            assertEquals(0L, past.logStartOffset);
            assertEquals(1L, past.logEndOffset, "past the end is out of range, not caught up");
        }
    }

    @Test
    @DisplayName("a batch with one oversized record is rejected whole and leaves the log untouched")
    void oversizedBatchIsAtomic(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            List<PartitionLog.KeyValue> mixed = batch("fine");
            mixed.add(new PartitionLog.KeyValue(null, new byte[Records.MAX_RECORD_BYTES]));
            assertThrows(Records.RecordTooLargeException.class, () -> log.append(mixed));
            assertEquals(0L, log.endOffset());
            assertEquals(0L, log.append(batch("next")));
        }
    }
}
