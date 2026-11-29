package dev.devansh.loglet.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Startup recovery and the recovery point: what is trusted, what is verified,
 * and what happens when the bytes on disk disagree with either.
 */
class RecoveryTest {

    private static final int VALUE_BYTES = 100;
    private static final int RECORD_BYTES = Records.sizeOf(null, new byte[VALUE_BYTES]);

    private static List<PartitionLog.KeyValue> filler(int count) {
        List<PartitionLog.KeyValue> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new PartitionLog.KeyValue(null, new byte[VALUE_BYTES]));
        }
        return records;
    }

    /** Flip a payload byte of the record at {@code index} within a segment file. */
    private static void corrupt(File segment, int index) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(segment, "rw")) {
            long at = (long) index * RECORD_BYTES + RECORD_BYTES - 1;
            raf.seek(at);
            int b = raf.read();
            raf.seek(at);
            raf.write(b ^ 0x40);
        }
    }

    /** Pretend the last fsync before a crash covered only offsets below {@code offset}. */
    private static void setRecoveryPoint(File dir, long offset) throws IOException {
        CRC32C crc = new CRC32C();
        crc.update(ByteBuffer.allocate(8).putLong(0, offset));
        try (RandomAccessFile raf = new RandomAccessFile(new File(dir, PartitionLog.CHECKPOINT_FILE), "rw")) {
            raf.setLength(0);
            raf.writeLong(offset);
            raf.writeInt((int) crc.getValue());
        }
    }

    private static File segmentFile(File dir, long base) {
        return new File(dir, Segment.fileName(base) + ".log");
    }

    @Test
    @DisplayName("after a clean close, data below the recovery point is trusted rather than re-read")
    void cleanShutdownTrustsTheLog(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(filler(200));
        }
        // Damage a record deep in the trusted prefix. A full verification would find
        // it; opening below the recovery point does not look, which is the point.
        corrupt(segmentFile(dir, 0), 10);
        try (PartitionLog reopened = new PartitionLog(dir, new LogConfig())) {
            assertEquals(200L, reopened.endOffset(), "the verified prefix is not re-read");
        }

        // Without the checkpoint nothing is trusted, and the damage is found.
        assertTrue(new File(dir, PartitionLog.CHECKPOINT_FILE).delete());
        try (PartitionLog verified = new PartitionLog(dir, new LogConfig())) {
            assertEquals(10L, verified.endOffset(), "full recovery truncates at the bad record");
        }
    }

    @Test
    @DisplayName("everything above the recovery point is verified, so a torn write after the last fsync is caught")
    void dataAfterTheRecoveryPointIsVerified(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(filler(200));
        }
        setRecoveryPoint(dir, 120);
        corrupt(segmentFile(dir, 0), 150);
        try (PartitionLog reopened = new PartitionLog(dir, new LogConfig())) {
            assertEquals(150L, reopened.endOffset());
            assertEquals(150L, reopened.append(filler(1)), "appends continue at the truncation point");
        }
    }

    @Test
    @DisplayName("a checkpoint with a bad checksum is ignored and everything is verified")
    void garbageCheckpointMeansVerifyEverything(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(filler(50));
        }
        try (RandomAccessFile raf = new RandomAccessFile(new File(dir, PartitionLog.CHECKPOINT_FILE), "rw")) {
            raf.writeLong(1_000_000L);                  // claims far more than exists, with no valid CRC
        }
        corrupt(segmentFile(dir, 0), 5);
        try (PartitionLog reopened = new PartitionLog(dir, new LogConfig())) {
            assertEquals(5L, reopened.endOffset());
        }
    }

    @Test
    @DisplayName("a zeroed index file - what a power cut leaves of an unsynced file - is rebuilt from the log")
    void zeroedIndexIsRebuilt(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentBytes(16 * 1024).indexIntervalBytes(512);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            for (int i = 0; i < 400; i++) {
                log.append(filler(1));
            }
        }
        File index = new File(dir, Segment.fileName(0) + ".index");
        long length = index.length();
        try (RandomAccessFile raf = new RandomAccessFile(index, "rw")) {
            raf.write(new byte[(int) length]);
        }
        try (PartitionLog reopened = new PartitionLog(dir, config)) {
            assertEquals(400L, reopened.endOffset());
            for (long offset = 0; offset < 400; offset += 7) {
                assertEquals(offset, reopened.readRecords(offset, 1 << 16).get(0).offset());
            }
        }
    }

    @Test
    @DisplayName("a corrupt sealed segment loses its tail, not its successors, and reads skip the gap")
    void corruptSealedSegmentLeavesAGap(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentBytes(10 * RECORD_BYTES);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            for (int i = 0; i < 35; i++) {
                log.append(filler(1));
            }
            assertTrue(log.segmentCount() >= 4);
        }
        assertTrue(new File(dir, PartitionLog.CHECKPOINT_FILE).delete());
        corrupt(segmentFile(dir, 0), 6);

        try (PartitionLog reopened = new PartitionLog(dir, config)) {
            assertEquals(35L, reopened.endOffset(), "later segments are kept");
            List<Records.Record> fromGap = reopened.readRecords(7, 1 << 16);
            assertEquals(10L, fromGap.get(0).offset(), "a read in the gap resumes at the next segment");
            assertEquals(5L, reopened.readRecords(5, 1 << 16).get(0).offset());
        }
    }

    @Test
    @DisplayName("leftover .deleted files from an interrupted deletion are removed on open")
    void deletedFilesAreCleanedUp(@TempDir File dir) throws IOException {
        try (PartitionLog log = new PartitionLog(dir, new LogConfig())) {
            log.append(filler(3));
        }
        File leftover = new File(dir, Segment.fileName(999) + ".log" + Segment.DELETED_SUFFIX);
        assertTrue(leftover.createNewFile());
        try (PartitionLog reopened = new PartitionLog(dir, new LogConfig())) {
            assertEquals(3L, reopened.endOffset());
        }
        assertTrue(!leftover.exists());
    }

    @Test
    @DisplayName("a gap followed by an emptied segment still reaches the next records, and does not block retention")
    void gapThenEmptySegment(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentBytes(10 * RECORD_BYTES);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            for (int i = 0; i < 60; i++) {
                log.append(filler(1));
            }
        }
        assertTrue(new File(dir, PartitionLog.CHECKPOINT_FILE).delete());
        corrupt(segmentFile(dir, 0), 2);
        try (RandomAccessFile raf = new RandomAccessFile(segmentFile(dir, 10), "rw")) {
            raf.setLength(0);                            // what a power cut can leave of a file
        }
        try (PartitionLog reopened = new PartitionLog(dir, config.copy().retentionMs(1))) {
            assertEquals(20L, reopened.readRecords(2, 1 << 16).get(0).offset(),
                    "the read skips the truncated tail and the empty segment");
            reopened.flush();
            List<Segment> removed = reopened.applyRetention(Long.MAX_VALUE / 2);
            assertEquals(reopened.segmentCount() + removed.size() - 1, removed.size(),
                    "every sealed segment expires, the empty one included");
            for (Segment segment : removed) {
                segment.delete();
            }
        }
    }
}
