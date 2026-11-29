package dev.devansh.loglet.broker;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.devansh.loglet.client.LogletClient;
import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Records;

/**
 * The broker in its own JVM, killed with SIGKILL in the middle of a write load,
 * several times over. After every restart, every record that was acknowledged
 * must be there, byte for byte, at the offset it was acknowledged with — and the
 * log must accept appends again.
 *
 * <p>A SIGKILL does not lose the page cache, so this does not prove fsync works
 * (only pulling the power does). It proves the rest: acknowledgements are only
 * sent for data that was written, a write torn by the kill is truncated rather
 * than served, the recovery point never claims more than is there, and the
 * offsets after recovery continue without reuse.
 */
class CrashRecoveryTest {

    private static final int ROUNDS = 4;

    @Test
    @DisplayName("SIGKILL mid-load, repeatedly: every acknowledged record survives exactly")
    void killNineRepeatedly(@TempDir Path dir) throws Exception {
        File data = dir.resolve("data").toFile();
        TreeMap<Long, byte[]> acked = new TreeMap<>();
        long sequence = 0;

        for (int round = 0; round < ROUNDS; round++) {
            int port = freePort();
            Process broker = startBroker(data, port);
            try (LogletClient client = connect(port)) {
                verify(client, acked);
                if (round == 0) {
                    client.createTopic("crash", 1);
                }
                long until = System.currentTimeMillis() + 300 + round * 100L;
                while (System.currentTimeMillis() < until) {
                    List<PartitionLog.KeyValue> batch = new ArrayList<>();
                    int size = 1 + (int) (sequence % 37);
                    for (int i = 0; i < size; i++) {
                        batch.add(new PartitionLog.KeyValue(null, payload(sequence++)));
                    }
                    byte ack = sequence % 2 == 0 ? Protocol.ACK_FSYNCED : Protocol.ACK_WRITTEN;
                    long base = client.produce("crash", 0, batch, ack);
                    for (int i = 0; i < batch.size(); i++) {
                        acked.put(base + i, batch.get(i).value());
                    }
                }
                // Keep writing without waiting for answers while the kill lands, so
                // a write is likely to be torn mid-record.
                Thread spammer = new Thread(() -> {
                    try (LogletClient c = connect(port)) {
                        while (true) {
                            c.produce("crash", 0, List.of(new PartitionLog.KeyValue(null, new byte[8192])),
                                    Protocol.ACK_WRITTEN);
                        }
                    } catch (Exception expected) {
                        // the broker died
                    }
                });
                spammer.start();
                Thread.sleep(20);
                broker.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
                spammer.join(10_000);
            } finally {
                broker.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            }
        }

        int port = freePort();
        Process broker = startBroker(data, port);
        try (LogletClient client = connect(port)) {
            verify(client, acked);
            long end = client.metadata().get("crash")[0];
            assertEquals(end, client.produceOne("crash", 0, null, LogletClient.utf8("after")),
                    "appends continue at the recovered end without reusing an offset");
        } finally {
            broker.destroy();
            broker.waitFor(10, TimeUnit.SECONDS);
        }
        assertTrue(acked.size() > 100, "the load actually ran: " + acked.size() + " acknowledged records");
    }

    /** Every acknowledged offset holds exactly the bytes it was acknowledged with. */
    private static void verify(LogletClient client, TreeMap<Long, byte[]> acked) throws IOException {
        if (acked.isEmpty()) {
            return;
        }
        long offset = acked.firstKey();
        long last = acked.lastKey();
        Map<Long, byte[]> seen = new TreeMap<>();
        while (offset <= last) {
            LogletClient.FetchResult result = client.fetch("crash", 0, offset, 1 << 20);
            assertTrue(!result.records().isEmpty(), "offset " + offset + " of " + last + " is missing");
            for (Records.Record record : result.records()) {
                seen.put(record.offset(), record.value());
            }
            offset = result.nextOffset(offset);
        }
        for (Map.Entry<Long, byte[]> e : acked.entrySet()) {
            assertArrayEquals(e.getValue(), seen.get(e.getKey()), "offset " + e.getKey());
        }
    }

    private static byte[] payload(long sequence) {
        byte[] text = ("record-" + sequence + "-").getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(text.length + (int) (sequence % 200));
        buf.put(text);
        while (buf.hasRemaining()) {
            buf.put((byte) (sequence * 31 + buf.position()));
        }
        return buf.array();
    }

    private static Process startBroker(File data, int port) throws IOException {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
                "dev.devansh.loglet.Loglet", "server", "--data", data.getAbsolutePath(),
                "--port", String.valueOf(port), "--fsync", "batch")
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
    }

    private static LogletClient connect(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try {
                return new LogletClient("127.0.0.1", port);
            } catch (IOException e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
