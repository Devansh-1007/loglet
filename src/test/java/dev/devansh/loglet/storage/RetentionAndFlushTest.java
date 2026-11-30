package dev.devansh.loglet.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RetentionAndFlushTest {

    private static List<PartitionLog.KeyValue> filler(int count, int size) {
        List<PartitionLog.KeyValue> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new PartitionLog.KeyValue(null, new byte[size]));
        }
        return records;
    }

    @Test
    @DisplayName("time retention removes whole sealed segments, oldest first, and never the active one")
    void timeRetention(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentBytes(4096).retentionMs(60_000);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            long t0 = 1_000_000L;
            for (int i = 0; i < 30; i++) {
                log.append(filler(1, 500), t0 + i);
            }
            log.flush();
            int segments = log.segmentCount();
            assertTrue(segments > 3);

            assertTrue(log.applyRetention(t0 + 1_000).isEmpty(), "nothing is old enough yet");

            List<Segment> removed = log.applyRetention(t0 + 10_000_000);
            assertEquals(segments - 1, removed.size(), "every sealed segment expires; the active one stays");
            assertEquals(log.endOffset(), log.endOffset());
            assertTrue(log.startOffset() > 0);
            assertThrows(PartitionLog.OffsetOutOfRangeException.class, () -> log.read(0, 1024));
            assertEquals(log.startOffset(), log.readRecords(log.startOffset(), 1 << 16).get(0).offset());

            for (Segment segment : removed) {
                segment.delete();
            }
        }
    }

    @Test
    @DisplayName("size retention keeps at least retentionBytes, deleting only whole segments")
    void sizeRetention(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentBytes(4096).retentionMs(-1).retentionBytes(8192);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            for (int i = 0; i < 60; i++) {
                log.append(filler(1, 500));
            }
            log.flush();
            for (Segment segment : log.applyRetention(System.currentTimeMillis())) {
                segment.delete();
            }
            assertTrue(log.sizeInBytes() >= 8192, "never below the retention size");
            assertTrue(log.sizeInBytes() < 8192 + 4096 + 600, "but within one segment of it");
        }
    }

    @Test
    @DisplayName("segments that are not yet durable are never expired")
    void unflushedSegmentsAreKept(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentBytes(4096).retentionMs(0);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            for (int i = 0; i < 30; i++) {
                log.append(filler(1, 500), 1000 + i);
            }
            assertTrue(log.applyRetention(Long.MAX_VALUE / 2).isEmpty());
            log.flush();
            assertFalse(log.applyRetention(Long.MAX_VALUE / 2).isEmpty());
        }
    }

    @Test
    @DisplayName("a quiet partition still rolls once its active segment is segmentMs old")
    void timeBasedRoll(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().segmentMs(1000);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            log.append(filler(1, 10), 5_000);
            log.append(filler(1, 10), 5_500);
            assertEquals(1, log.segmentCount());
            log.append(filler(1, 10), 6_000);
            assertEquals(2, log.segmentCount());
        }
    }

    @Test
    @DisplayName("flush tracks the durable offset, and the policy says when one is due")
    void flushPolicy(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().fsync(LogConfig.Fsync.BATCH).flushIntervalRecords(10).flushIntervalMs(500);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            assertFalse(log.flushDue(0));
            log.append(filler(3, 10), 1000);
            assertEquals(0L, log.durableOffset());
            assertFalse(log.flushDue(1100), "neither threshold reached");
            assertTrue(log.flushDue(1500), "the oldest unflushed append is flushIntervalMs old");
            log.append(filler(7, 10), 1001);
            assertTrue(log.flushDue(1001), "flushIntervalRecords reached");
            assertEquals(10L, log.flush());
            assertEquals(10L, log.durableOffset());
            assertFalse(log.flushDue(99_999));
        }
        LogConfig always = new LogConfig().fsync(LogConfig.Fsync.ALWAYS);
        try (PartitionLog log = new PartitionLog(new File(dir, "a"), always)) {
            log.append(filler(1, 10));
            assertTrue(log.flushDue(0));
        }
    }

    @Test
    @DisplayName("flushes run concurrently with appends and never report more than was written")
    void flushRacesAppend(@TempDir File dir) throws Exception {
        LogConfig config = new LogConfig().segmentBytes(64 * 1024);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread flusher = new Thread(() -> {
                try {
                    while (!Thread.currentThread().isInterrupted() && log.endOffset() < 20_000) {
                        long durable = log.flush();
                        if (durable > log.endOffset()) {
                            throw new AssertionError("durable " + durable + " beyond end");
                        }
                    }
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            flusher.start();
            for (int i = 0; i < 2_000; i++) {
                log.append(filler(10, 50));
            }
            flusher.join();
            assertEquals(null, failure.get());
            assertEquals(20_000L, log.flush());
            assertTrue(log.segmentCount() > 10);
        }
        try (PartitionLog reopened = new PartitionLog(dir, config)) {
            assertEquals(20_000L, reopened.endOffset());
        }
    }

    @Test
    @DisplayName("under fsync=always consumers see only durable records, so they never read one a power cut could erase")
    void alwaysHidesUndurableRecords(@TempDir File dir) throws IOException {
        LogConfig config = new LogConfig().fsync(LogConfig.Fsync.ALWAYS);
        try (PartitionLog log = new PartitionLog(dir, config)) {
            log.append(filler(3, 10));
            log.flush();
            log.append(filler(2, 10));

            PartitionLog.FetchSlice slice = log.read(0, 1 << 20);
            assertEquals(3L, slice.highWatermark(), "the high watermark is the durable offset");
            assertEquals(3, log.readRecords(0, 1 << 20).size(), "the two unflushed records are not served");
            assertTrue(log.readRecords(3, 1 << 20).isEmpty());

            log.flush();
            assertEquals(5, log.readRecords(0, 1 << 20).size());
        }
        LogConfig batch = new LogConfig().fsync(LogConfig.Fsync.BATCH);
        try (PartitionLog log = new PartitionLog(new File(dir, "b"), batch)) {
            log.append(filler(2, 10));
            assertEquals(2, log.readRecords(0, 1 << 20).size(), "other policies serve what is written");
        }
    }
}
