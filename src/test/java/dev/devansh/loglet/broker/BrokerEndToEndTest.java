package dev.devansh.loglet.broker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.devansh.loglet.client.LogletClient;
import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Records;

/**
 * End-to-end tests: a real broker on a real (ephemeral) port, driven by the real
 * client. Port 0 lets the OS pick, so these run in parallel with anything else on
 * the machine and never collide in CI.
 */
class BrokerEndToEndTest {

    private static List<PartitionLog.KeyValue> batch(String... values) {
        List<PartitionLog.KeyValue> records = new ArrayList<>();
        for (String value : values) {
            records.add(new PartitionLog.KeyValue(null, value.getBytes(StandardCharsets.UTF_8)));
        }
        return records;
    }

    private static String text(Records.Record record) {
        return new String(record.value, StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("produce then fetch returns the same records in the same order")
    void produceAndFetch(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("orders", 1);
                assertEquals(0L, client.produce("orders", 0, batch("a", "b", "c"), Protocol.ACK_WRITTEN));

                LogletClient.FetchResult result = client.fetch("orders", 0, 0, 1 << 20);
                assertEquals(3, result.records.size());
                assertEquals(3L, result.highWatermark);
                assertEquals("a", text(result.records.get(0)));
                assertEquals("c", text(result.records.get(2)));
            }
        }
    }

    @Test
    @DisplayName("a consumer resumes from an offset and sees only what follows it")
    void fetchFromOffset(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("events", 1);
                client.produce("events", 0, batch("0", "1", "2", "3", "4"), Protocol.ACK_WRITTEN);

                LogletClient.FetchResult result = client.fetch("events", 0, 3, 1 << 20);
                assertEquals(2, result.records.size());
                assertEquals(3L, result.records.get(0).offset);

                assertTrue(client.fetch("events", 0, 5, 1 << 20).records.isEmpty(),
                        "a caught-up consumer gets an empty batch, not an error");
            }
        }
    }

    @Test
    @DisplayName("partitions are independent logs with their own offset sequences")
    void partitionsAreIndependent(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("multi", 3);
                assertEquals(0L, client.produce("multi", 0, batch("p0-a"), Protocol.ACK_WRITTEN));
                assertEquals(0L, client.produce("multi", 2, batch("p2-a", "p2-b"), Protocol.ACK_WRITTEN));

                assertEquals(1, client.fetch("multi", 0, 0, 1 << 20).records.size());
                assertEquals(2, client.fetch("multi", 2, 0, 1 << 20).records.size());
                assertTrue(client.fetch("multi", 1, 0, 1 << 20).records.isEmpty());

                Map<String, long[]> metadata = client.metadata();
                assertEquals(3, metadata.get("multi").length);
                assertEquals(1L, metadata.get("multi")[0]);
                assertEquals(0L, metadata.get("multi")[1]);
                assertEquals(2L, metadata.get("multi")[2]);
            }
        }
    }

    @Test
    @DisplayName("committed offsets survive a broker restart")
    void offsetsAreDurable(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("billing", 1);
                client.produce("billing", 0, batch("x", "y"), Protocol.ACK_FSYNCED);
                assertEquals(-1L, client.committed("group-a", "billing", 0));
                client.commit("group-a", "billing", 0, 2L);
                assertEquals(2L, client.committed("group-a", "billing", 0));
            }
        }

        try (Broker restarted = new Broker(dir, 0, new LogConfig())) {
            restarted.start();
            try (LogletClient client = new LogletClient("127.0.0.1", restarted.port())) {
                assertEquals(2L, client.committed("group-a", "billing", 0),
                        "offsets are replayed from the internal __offsets log");
                assertEquals(2, client.fetch("billing", 0, 0, 1 << 20).records.size());
            }
        }
    }

    @Test
    @DisplayName("topics and their data are rediscovered from disk on restart")
    void topicsSurviveRestart(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("persisted", 2);
                client.produce("persisted", 1, batch("survivor"), Protocol.ACK_FSYNCED);
            }
        }

        try (Broker restarted = new Broker(dir, 0, new LogConfig())) {
            restarted.start();
            try (LogletClient client = new LogletClient("127.0.0.1", restarted.port())) {
                assertEquals(2, client.metadata().get("persisted").length);
                assertEquals("survivor",
                        text(client.fetch("persisted", 1, 0, 1 << 20).records.get(0)));
            }
        }
    }

    @Test
    @DisplayName("errors come back as codes on a live connection instead of killing it")
    void errorsAreReportedNotFatal(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("known", 1);

                LogletClient.LogletException unknownTopic = assertThrows(
                        LogletClient.LogletException.class,
                        () -> client.fetch("nope", 0, 0, 1024));
                assertEquals(Protocol.ERR_UNKNOWN_TOPIC, unknownTopic.errorCode);

                LogletClient.LogletException badPartition = assertThrows(
                        LogletClient.LogletException.class,
                        () -> client.fetch("known", 9, 0, 1024));
                assertEquals(Protocol.ERR_UNKNOWN_PARTITION, badPartition.errorCode);

                LogletClient.LogletException duplicate = assertThrows(
                        LogletClient.LogletException.class,
                        () -> client.createTopic("known", 1));
                assertEquals(Protocol.ERR_TOPIC_EXISTS, duplicate.errorCode);

                // The connection is still usable after three rejected requests.
                client.produce("known", 0, batch("still here"), Protocol.ACK_WRITTEN);
                assertEquals(1, client.fetch("known", 0, 0, 1 << 20).records.size());
            }
        }
    }

    @Test
    @DisplayName("a response larger than one socket write is reassembled correctly")
    void largeFetchSpansManyWrites(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port(), 30_000)) {
                client.createTopic("bulk", 1);

                byte[] value = new byte[4096];
                List<PartitionLog.KeyValue> records = new ArrayList<>();
                for (int i = 0; i < 512; i++) {
                    records.add(new PartitionLog.KeyValue(null, value));
                }
                client.produce("bulk", 0, records, Protocol.ACK_WRITTEN);

                // ~2 MiB in one response: far more than a socket buffer, so this
                // only passes if partial writes and transferTo resumption work.
                LogletClient.FetchResult result = client.fetch("bulk", 0, 0, 8 << 20);
                assertEquals(512, result.records.size());
                assertEquals(4096, result.records.get(511).value.length);
            }
        }
    }

    @Test
    @DisplayName("many small requests on one connection are answered in order")
    void pipelinedRequests(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("chatty", 1);
                for (int i = 0; i < 200; i++) {
                    assertEquals(i, client.produceOne("chatty", 0, null,
                            LogletClient.utf8("m" + i)));
                }
                LogletClient.FetchResult result = client.fetch("chatty", 0, 0, 1 << 20);
                assertEquals(200, result.records.size());
                assertEquals("m199", text(result.records.get(199)));
            }
        }
    }
}
