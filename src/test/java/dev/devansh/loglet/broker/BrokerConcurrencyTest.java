package dev.devansh.loglet.broker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.devansh.loglet.client.LogletClient;
import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;

/**
 * The parts of the broker that only exist because more than one thing happens at
 * once: group commit, long polling, backpressure and background retention.
 */
class BrokerConcurrencyTest {

    private static List<PartitionLog.KeyValue> batch(String value) {
        return List.of(new PartitionLog.KeyValue(null, value.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    @DisplayName("concurrent durable producers share fsyncs: far fewer fsyncs than acknowledgements")
    void groupCommit(@TempDir File dir) throws Exception {
        int producers = 16;
        int requestsEach = 40;
        try (Broker broker = new Broker(dir, 0, new LogConfig().fsync(LogConfig.Fsync.NEVER))) {
            broker.start();
            try (LogletClient admin = new LogletClient("127.0.0.1", broker.port())) {
                admin.createTopic("ledger", 1);
            }
            long fsyncsBefore = broker.fsyncCount();
            CountDownLatch go = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            List<Thread> threads = new ArrayList<>();
            for (int p = 0; p < producers; p++) {
                int id = p;
                Thread t = new Thread(() -> {
                    try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                        go.await();
                        for (int i = 0; i < requestsEach; i++) {
                            client.produce("ledger", 0, batch(id + ":" + i), Protocol.ACK_FSYNCED);
                        }
                    } catch (Throwable e) {
                        failure.set(e);
                    }
                });
                threads.add(t);
                t.start();
            }
            go.countDown();
            for (Thread t : threads) {
                t.join();
            }
            assertEquals(null, failure.get());

            long acks = (long) producers * requestsEach;
            long fsyncs = broker.fsyncCount() - fsyncsBefore;
            assertTrue(fsyncs > 0, "durable acks require fsyncs even under fsync=never");
            assertTrue(fsyncs < acks, "fsyncs (" + fsyncs + ") should be shared across " + acks + " acks");

            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                assertEquals(acks, client.metadata().get("ledger")[0]);
            }
        }
    }

    @Test
    @DisplayName("a long poll returns as soon as a record is appended, not at its deadline")
    void longPollWakesOnAppend(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient consumer = new LogletClient("127.0.0.1", broker.port());
                 LogletClient producer = new LogletClient("127.0.0.1", broker.port())) {
                consumer.createTopic("live", 1);

                AtomicReference<LogletClient.FetchResult> got = new AtomicReference<>();
                long start = System.nanoTime();
                Thread waiter = new Thread(() -> {
                    try {
                        got.set(consumer.fetch("live", 0, 0, 1 << 16, 10_000));
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
                waiter.start();
                Thread.sleep(200);
                assertTrue(waiter.isAlive(), "the fetch is parked while there is nothing to return");

                producer.produceOne("live", 0, null, LogletClient.utf8("hello"));
                waiter.join(5_000);
                long elapsedMs = (System.nanoTime() - start) / 1_000_000;

                assertEquals(1, got.get().records().size());
                assertTrue(elapsedMs < 5_000, "woken by the append after " + elapsedMs + "ms");
            }
        }
    }

    @Test
    @DisplayName("a long poll with nothing to return comes back empty at its deadline")
    void longPollTimesOut(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("quiet", 1);
                long start = System.nanoTime();
                LogletClient.FetchResult result = client.fetch("quiet", 0, 0, 1 << 16, 300);
                long elapsedMs = (System.nanoTime() - start) / 1_000_000;
                assertTrue(result.records().isEmpty());
                assertTrue(elapsedMs >= 250 && elapsedMs < 3_000, "waited " + elapsedMs + "ms");

                // The connection is usable again afterwards.
                client.produceOne("quiet", 0, null, LogletClient.utf8("x"));
                assertEquals(1, client.fetch("quiet", 0, 0, 1 << 16, 300).records().size());
            }
        }
    }

    @Test
    @DisplayName("thousands of pipelined requests from a client that is not reading are all answered, in order")
    void backpressurePreservesEveryResponse(@TempDir File dir) throws Exception {
        int requests = Connection.MAX_QUEUED_RESPONSES * 8;
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            pipelineWithoutReading(broker.port(), requests);
        }
    }

    private static void pipelineWithoutReading(int port, int requests) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(10_000);
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            for (int i = 0; i < requests; i++) {
                out.writeInt(6);
                out.writeShort(Protocol.API_METADATA);
                out.writeInt(i);
            }
            out.flush();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            for (int i = 0; i < requests; i++) {
                int length = in.readInt();
                assertEquals(i, in.readInt(), "responses leave in request order");
                assertEquals(Protocol.ERR_NONE, in.readShort());
                in.readFully(new byte[length - 6]);
            }
        }
    }

    @Test
    @DisplayName("the housekeeping thread expires old segments and consumers see the new start offset")
    void backgroundRetention(@TempDir File dir) throws Exception {
        LogConfig config = new LogConfig()
                .segmentBytes(4096)
                .retentionBytes(8192)
                .retentionCheckIntervalMs(50)
                .fileDeleteDelayMs(0)
                .flushIntervalMs(20);
        try (Broker broker = new Broker(dir, 0, config)) {
            broker.start();
            try (LogletClient client = new LogletClient("127.0.0.1", broker.port())) {
                client.createTopic("rolling", 1);
                byte[] value = new byte[400];
                for (int i = 0; i < 100; i++) {
                    client.produce("rolling", 0, List.of(new PartitionLog.KeyValue(null, value)),
                            Protocol.ACK_FSYNCED);
                }
                long deadline = System.currentTimeMillis() + 5_000;
                long start = 0;
                while (start == 0 && System.currentTimeMillis() < deadline) {
                    Thread.sleep(50);
                    long end = client.metadata().get("rolling")[0];
                    start = client.fetch("rolling", 0, end, 1).logStartOffset();
                }
                assertTrue(start > 0, "old segments were expired");
                LogletClient.LogletException expired = org.junit.jupiter.api.Assertions.assertThrows(
                        LogletClient.LogletException.class, () -> client.fetch("rolling", 0, 0, 1024));
                assertEquals(Protocol.ERR_OFFSET_OUT_OF_RANGE, expired.errorCode);
                assertEquals(start, client.fetch("rolling", 0, start, 1024).records().get(0).offset());
            }
            File[] remaining = new File(dir, "rolling-0").listFiles((d, n) -> n.endsWith(".log"));
            assertTrue(remaining != null && remaining.length <= 4, "expired files are deleted from disk");
        }
    }

    /** Write {@code count} produce frames, preceded by a long-poll fetch, in one socket write. */
    private static byte[] longPollThenProduces(int count) throws Exception {
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        byte[] topic = "jam".getBytes(StandardCharsets.UTF_8);
        out.writeInt(2 + 4 + 2 + topic.length + 4 + 8 + 4 + 4);
        out.writeShort(Protocol.API_FETCH);
        out.writeInt(0);
        out.writeShort(topic.length);
        out.write(topic);
        out.writeInt(0);
        out.writeLong(0);
        out.writeInt(1 << 16);
        out.writeInt(1_000);
        for (int i = 1; i <= count; i++) {
            out.writeInt(2 + 4 + 2 + topic.length + 4 + 1 + 4 + 4 + 4 + 1);
            out.writeShort(Protocol.API_PRODUCE);
            out.writeInt(i);
            out.writeShort(topic.length);
            out.write(topic);
            out.writeInt(0);
            out.writeByte(Protocol.ACK_WRITTEN);
            out.writeInt(1);
            out.writeInt(-1);
            out.writeInt(1);
            out.writeByte('x');
        }
        return bytes.toByteArray();
    }

    @Test
    @DisplayName("frames held back by a full outbox are answered once it drains, with no further bytes from the client")
    void heldBackFramesAreNotStranded(@TempDir File dir) throws Exception {
        int produces = Connection.MAX_QUEUED_RESPONSES + 43;
        try (Broker broker = new Broker(dir, 0, new LogConfig())) {
            broker.start();
            try (LogletClient admin = new LogletClient("127.0.0.1", broker.port())) {
                admin.createTopic("jam", 1);
            }
            try (Socket socket = new Socket("127.0.0.1", broker.port())) {
                socket.setSoTimeout(5_000);
                socket.getOutputStream().write(longPollThenProduces(produces));
                socket.getOutputStream().flush();
                DataInputStream in = new DataInputStream(socket.getInputStream());
                for (int i = 0; i <= produces; i++) {
                    int length = in.readInt();
                    assertEquals(i, in.readInt(), "response " + i + " of " + produces);
                    in.readFully(new byte[length - 4]);
                }
            }
        }
    }

    @Test
    @DisplayName("a client that half-closes after sending still receives every response")
    void halfCloseStillGetsAnswers(@TempDir File dir) throws Exception {
        try (Broker broker = new Broker(dir, 0, new LogConfig());
             Socket socket = new Socket()) {
            broker.start();
            socket.connect(new java.net.InetSocketAddress("127.0.0.1", broker.port()));
            socket.setSoTimeout(5_000);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            for (int i = 0; i < 50; i++) {
                out.writeInt(6);
                out.writeShort(Protocol.API_METADATA);
                out.writeInt(i);
            }
            out.flush();
            socket.shutdownOutput();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            for (int i = 0; i < 50; i++) {
                int length = in.readInt();
                assertEquals(i, in.readInt());
                in.readFully(new byte[length - 4]);
            }
            assertEquals(-1, in.read(), "then the broker closes its side");
        }
    }
}
