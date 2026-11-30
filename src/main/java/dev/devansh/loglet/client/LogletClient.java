package dev.devansh.loglet.client;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Records;

/**
 * A blocking client. One socket, one request in flight, responses matched by
 * correlation id.
 *
 * <p>Blocking is the right default for a client: it is easy to reason about and
 * a consumer is usually a loop that wants the next batch anyway. Throughput
 * comes from <em>batching</em> — {@link #produce} sends many records in one
 * request — not from concurrency. That distinction is the point of the benchmark:
 * batch size moves the number by two orders of magnitude, thread count barely
 * moves it at all.
 *
 * <p>Not thread-safe. Give each thread its own client, exactly as you would a
 * JDBC connection.
 */
public final class LogletClient implements AutoCloseable {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private int correlationId;

    public LogletClient(String host, int port) throws IOException {
        this(host, port, 10_000);
    }

    public LogletClient(String host, int port, int timeoutMillis) throws IOException {
        this.socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), timeoutMillis);
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(timeoutMillis);
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024));
        this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 64 * 1024));
    }

    /** Records returned by a fetch, plus how far the log goes. */
    /**
     * @param highWatermark the log end offset when the fetch was answered
     * @param logStartOffset the oldest offset retention has kept; fetching below
     *     it is {@code ERR_OFFSET_OUT_OF_RANGE}
     */
    public record FetchResult(List<Records.Record> records, long highWatermark, long logStartOffset) {
        /** Offset to ask for next: one past the last record, or where we already were. */
        public long nextOffset(long currentOffset) {
            return records.isEmpty() ? currentOffset : records.get(records.size() - 1).offset() + 1;
        }
    }

    // ---- APIs -----------------------------------------------------------

    public int createTopic(String topic, int partitions) throws IOException {
        ByteBuffer body = ByteBuffer.allocate(Protocol.stringSize(topic) + 4);
        Protocol.putString(body, topic);
        body.putInt(partitions);
        body.flip();
        ByteBuffer response = request(Protocol.API_CREATE_TOPIC, body);
        return response.getInt();
    }

    /** Create the topic unless it is already there. */
    public void ensureTopic(String topic, int partitions) throws IOException {
        try {
            createTopic(topic, partitions);
        } catch (LogletException e) {
            if (e.errorCode != Protocol.ERR_TOPIC_EXISTS) {
                throw e;
            }
        }
    }

    /** @return the offset assigned to the first record of the batch. */
    public long produce(String topic, int partition, List<PartitionLog.KeyValue> records, byte ackMode)
            throws IOException {
        int size = Protocol.stringSize(topic) + 4 + 1 + 4;
        for (PartitionLog.KeyValue kv : records) {
            size += 4 + (kv.key() == null ? 0 : kv.key().length) + 4 + kv.value().length;
        }
        ByteBuffer body = ByteBuffer.allocate(size);
        Protocol.putString(body, topic);
        body.putInt(partition);
        body.put(ackMode);
        body.putInt(records.size());
        for (PartitionLog.KeyValue kv : records) {
            if (kv.key() == null) {
                body.putInt(-1);
            } else {
                body.putInt(kv.key().length);
                body.put(kv.key());
            }
            body.putInt(kv.value().length);
            body.put(kv.value());
        }
        body.flip();
        ByteBuffer response = request(Protocol.API_PRODUCE, body);
        long baseOffset = response.getLong();
        response.getLong();                          // log end offset, unused here
        return baseOffset;
    }

    public long produceOne(String topic, int partition, byte[] key, byte[] value) throws IOException {
        List<PartitionLog.KeyValue> one = new ArrayList<>(1);
        one.add(new PartitionLog.KeyValue(key, value));
        return produce(topic, partition, one, Protocol.ACK_WRITTEN);
    }

    public FetchResult fetch(String topic, int partition, long offset, int maxBytes) throws IOException {
        return fetch(topic, partition, offset, maxBytes, 0);
    }

    /**
     * Fetch, and if the consumer is caught up, let the broker hold the request for
     * up to {@code maxWaitMs} until something arrives. The call returns as soon as
     * there is data, so a tailing consumer sees a new record within a round trip
     * of its append, without polling.
     */
    public FetchResult fetch(String topic, int partition, long offset, int maxBytes, int maxWaitMs)
            throws IOException {
        ByteBuffer body = ByteBuffer.allocate(Protocol.stringSize(topic) + 4 + 8 + 4 + 4);
        Protocol.putString(body, topic);
        body.putInt(partition);
        body.putLong(offset);
        body.putInt(maxBytes);
        body.putInt(maxWaitMs);
        body.flip();
        int timeout = socket.getSoTimeout();
        if (maxWaitMs > 0 && timeout > 0 && timeout < maxWaitMs + 5_000) {
            socket.setSoTimeout(maxWaitMs + 5_000);
        }
        ByteBuffer response;
        try {
            response = request(Protocol.API_FETCH, body);
        } finally {
            socket.setSoTimeout(timeout);
        }
        long highWatermark = response.getLong();
        long logStartOffset = response.getLong();
        int byteCount = response.getInt();
        ByteBuffer payload = response.slice();
        payload.limit(byteCount);
        return new FetchResult(Records.readAll(payload), highWatermark, logStartOffset);
    }

    /**
     * Pick a partition for a key the way every Kafka-style producer does: hash the
     * key bytes, so one key always lands in one partition and stays ordered.
     */
    public static int partitionFor(byte[] key, int partitions) {
        return Math.floorMod(java.util.Arrays.hashCode(key), partitions);
    }

    public void commit(String group, String topic, int partition, long offset) throws IOException {
        ByteBuffer body = ByteBuffer.allocate(
                Protocol.stringSize(group) + Protocol.stringSize(topic) + 4 + 8);
        Protocol.putString(body, group);
        Protocol.putString(body, topic);
        body.putInt(partition);
        body.putLong(offset);
        body.flip();
        request(Protocol.API_COMMIT_OFFSET, body);
    }

    /** @return the committed offset, or -1 if this group has never committed. */
    public long committed(String group, String topic, int partition) throws IOException {
        ByteBuffer body = ByteBuffer.allocate(Protocol.stringSize(group) + Protocol.stringSize(topic) + 4);
        Protocol.putString(body, group);
        Protocol.putString(body, topic);
        body.putInt(partition);
        body.flip();
        return request(Protocol.API_FETCH_OFFSET, body).getLong();
    }

    /** topic name -> end offset of each partition. */
    public Map<String, long[]> metadata() throws IOException {
        ByteBuffer response = request(Protocol.API_METADATA, null);
        int topicCount = response.getInt();
        Map<String, long[]> out = new LinkedHashMap<>();
        for (int t = 0; t < topicCount; t++) {
            String name = Protocol.getString(response);
            int partitions = response.getInt();
            long[] endOffsets = new long[partitions];
            for (int p = 0; p < partitions; p++) {
                endOffsets[p] = response.getLong();
            }
            out.put(name, endOffsets);
        }
        return out;
    }

    // ---- plumbing -------------------------------------------------------

    private ByteBuffer request(short apiKey, ByteBuffer body) throws IOException {
        int id = ++correlationId;
        int bodyLength = body == null ? 0 : body.remaining();

        out.writeInt(2 + 4 + bodyLength);
        out.writeShort(apiKey);
        out.writeInt(id);
        if (body != null) {
            out.write(body.array(), body.arrayOffset() + body.position(), bodyLength);
        }
        out.flush();

        int frameLength = in.readInt();
        if (frameLength <= 0 || frameLength > Protocol.MAX_FRAME_BYTES) {
            throw new IOException("bogus response frame length " + frameLength);
        }
        byte[] frame = new byte[frameLength];
        in.readFully(frame);

        ByteBuffer response = ByteBuffer.wrap(frame);
        int responseId = response.getInt();
        short errorCode = response.getShort();
        if (responseId != id) {
            throw new IOException("correlation id mismatch: sent " + id + ", got " + responseId);
        }
        if (errorCode == Protocol.ERR_OFFSET_OUT_OF_RANGE && response.remaining() >= 16) {
            throw new OffsetOutOfRangeException(response.getLong(), response.getLong());
        }
        if (errorCode != Protocol.ERR_NONE) {
            throw new LogletException(errorCode);
        }
        return response;
    }

    public static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }

    /** The broker answered with an error code. */
    public static class LogletException extends IOException {
        private static final long serialVersionUID = 1L;

        public final short errorCode;

        public LogletException(short errorCode) {
            super("loglet error: " + Protocol.errorName(errorCode));
            this.errorCode = errorCode;
        }
    }

    /** The offset asked for is not in the log; the log currently spans [start, end]. */
    public static class OffsetOutOfRangeException extends LogletException {
        private static final long serialVersionUID = 1L;

        public final long logStartOffset;
        public final long logEndOffset;

        public OffsetOutOfRangeException(long logStartOffset, long logEndOffset) {
            super(Protocol.ERR_OFFSET_OUT_OF_RANGE);
            this.logStartOffset = logStartOffset;
            this.logEndOffset = logEndOffset;
        }
    }
}
