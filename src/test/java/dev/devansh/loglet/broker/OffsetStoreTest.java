package dev.devansh.loglet.broker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;

class OffsetStoreTest {

    @Test
    @DisplayName("replay skips malformed records instead of looping on them forever")
    void malformedRecordsAreSkipped(@TempDir File dir) throws IOException {
        try (OffsetStore store = new OffsetStore(dir)) {
            store.commit("g", "t", 0, 5);
        }
        try (PartitionLog raw = new PartitionLog(new File(dir, "__offsets-0"), new LogConfig())) {
            raw.append(List.of(
                    new PartitionLog.KeyValue(null, new byte[8]),
                    new PartitionLog.KeyValue("g|t|0".getBytes(StandardCharsets.UTF_8), new byte[3])));
            raw.flush();
        }
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            try (OffsetStore store = new OffsetStore(dir)) {
                assertEquals(5L, store.fetch("g", "t", 0));
            }
        });
    }

    @Test
    @DisplayName("the latest commit wins on replay")
    void lastWriteWins(@TempDir File dir) throws IOException {
        try (OffsetStore store = new OffsetStore(dir)) {
            store.commit("g", "t", 0, 1);
            store.commit("g", "t", 0, 9);
            store.commit("g", "t", 1, 4);
        }
        try (OffsetStore store = new OffsetStore(dir)) {
            assertEquals(9L, store.fetch("g", "t", 0));
            assertEquals(4L, store.fetch("g", "t", 1));
            assertEquals(-1L, store.fetch("other", "t", 0));
        }
    }

    @Test
    @DisplayName("compaction drops history but replay still reconstructs every latest commit")
    void compaction(@TempDir File dir) throws IOException {
        LogConfig small = new LogConfig().segmentBytes(1024);
        try (OffsetStore store = new OffsetStore(dir, small)) {
            for (int round = 0; round < 50; round++) {
                for (int p = 0; p < 4; p++) {
                    store.commit("g", "t", p, round * 10L + p);
                }
            }
            int before = store.log().segmentCount();
            assertTrue(before >= OffsetStore.COMPACT_AT_SEGMENTS);
            List<dev.devansh.loglet.storage.Segment> removed = store.compact();
            assertFalse(removed.isEmpty());
            for (dev.devansh.loglet.storage.Segment segment : removed) {
                segment.delete();
            }
            assertTrue(store.log().segmentCount() < before);
        }
        try (OffsetStore store = new OffsetStore(dir, small)) {
            for (int p = 0; p < 4; p++) {
                assertEquals(490L + p, store.fetch("g", "t", p));
            }
        }
    }
}
