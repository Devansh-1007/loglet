package dev.devansh.loglet.broker;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Records;

/**
 * Turns a decoded request frame into a response.
 *
 * <p>Pure logic: no sockets, no selector, no partial reads. That separation is
 * what makes the broker testable without opening a port — every API below is
 * exercised by feeding it a {@link ByteBuffer} in a unit test.
 *
 * <p>A malformed request is answered with an error code and never allowed to
 * kill the connection or the loop: {@link BufferUnderflowException} from a
 * truncated body is caught here and turned into {@code ERR_INVALID_REQUEST}.
 *
 * <p>The handler never waits. A request that cannot be answered yet — a produce
 * that must be durable, a long-poll fetch with nothing to return — gets a
 * {@linkplain Response#deferred deferred} response, and the flush it needs is
 * handed to {@code flushRequests} (the flusher thread, in the broker).
 */
final class RequestHandler {

    /** Upper bound on a long poll, so a parked fetch cannot pin a connection forever. */
    static final int MAX_WAIT_MS = 30_000;

    private final TopicRegistry topics;
    private final OffsetStore offsets;
    private final Consumer<PartitionLog> flushRequests;

    RequestHandler(TopicRegistry topics, OffsetStore offsets, Consumer<PartitionLog> flushRequests) {
        this.topics = topics;
        this.offsets = offsets;
        this.flushRequests = flushRequests;
    }

    Response handle(ByteBuffer frame) {
        short apiKey;
        int correlationId;
        try {
            apiKey = frame.getShort();
            correlationId = frame.getInt();
        } catch (BufferUnderflowException e) {
            return null;                       // too short to even answer; drop it
        }

        try {
            switch (apiKey) {
                case Protocol.API_CREATE_TOPIC:
                    return createTopic(correlationId, frame);
                case Protocol.API_PRODUCE:
                    return produce(correlationId, frame);
                case Protocol.API_FETCH:
                    return fetch(correlationId, frame);
                case Protocol.API_COMMIT_OFFSET:
                    return commitOffset(correlationId, frame);
                case Protocol.API_FETCH_OFFSET:
                    return fetchOffset(correlationId, frame);
                case Protocol.API_METADATA:
                    return metadata(correlationId);
                default:
                    return Response.error(correlationId, Protocol.ERR_UNSUPPORTED_API);
            }
        } catch (Records.RecordTooLargeException e) {
            return Response.error(correlationId, Protocol.ERR_RECORD_TOO_LARGE);
        } catch (BufferUnderflowException | IllegalArgumentException e) {
            return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
        } catch (PartitionLog.OffsetOutOfRangeException e) {
            return Response.error(correlationId, Protocol.ERR_OFFSET_OUT_OF_RANGE);
        } catch (IOException e) {
            System.err.println("loglet: storage failure: " + e);
            return Response.error(correlationId, Protocol.ERR_STORAGE);
        } catch (RuntimeException e) {
            // A bug in one request handler must cost that request, not the broker:
            // an exception escaping here would unwind the event loop thread.
            System.err.println("loglet: internal error handling api " + apiKey + ": " + e);
            return Response.error(correlationId, Protocol.ERR_INTERNAL);
        }
    }

    // ---- APIs -----------------------------------------------------------

    private Response createTopic(int correlationId, ByteBuffer body) throws IOException {
        String topic = Protocol.getString(body);
        int partitions = body.getInt();
        boolean created = topics.create(topic, partitions);
        if (!created) {
            return Response.error(correlationId, Protocol.ERR_TOPIC_EXISTS);
        }
        ByteBuffer out = ByteBuffer.allocate(4);
        out.putInt(partitions).flip();
        return Response.of(correlationId, Protocol.ERR_NONE, out);
    }

    private Response produce(int correlationId, ByteBuffer body) throws IOException {
        String topic = Protocol.getString(body);
        int partition = body.getInt();
        byte ackMode = body.get();
        if (ackMode != Protocol.ACK_WRITTEN && ackMode != Protocol.ACK_FSYNCED) {
            return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
        }
        int count = body.getInt();
        // Every length below comes from the network, so each is checked against the
        // bytes actually present before it is used to size an allocation. A record
        // costs at least 8 bytes on the wire (two length fields), which bounds count.
        if (count < 0 || count > body.remaining() / 8) {
            return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
        }

        PartitionLog log = resolve(topic, partition);
        if (log == null) {
            return unknown(correlationId, topic);
        }

        List<PartitionLog.KeyValue> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int keyLength = body.getInt();
            if (keyLength < -1 || keyLength > body.remaining()) {
                return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
            }
            byte[] key = null;
            if (keyLength >= 0) {
                key = new byte[keyLength];
                body.get(key);
            }
            int valueLength = body.getInt();
            if (valueLength < 0 || valueLength > body.remaining()) {
                return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
            }
            byte[] value = new byte[valueLength];
            body.get(value);
            records.add(new PartitionLog.KeyValue(key, value));
        }

        long now = System.currentTimeMillis();
        long baseOffset = log.append(records, now);
        long endOffset = baseOffset + records.size();

        ByteBuffer out = ByteBuffer.allocate(16);
        out.putLong(baseOffset).putLong(endOffset).flip();
        Response ok = Response.of(correlationId, Protocol.ERR_NONE, out);

        // ACK_FSYNCED costs a device round trip; the producer chooses per request
        // whether it is buying durability or throughput. Either way the event loop
        // does not pay it: the ack waits in the outbox, not on this thread.
        if (ackMode == Protocol.ACK_FSYNCED || log.config().fsync == LogConfig.Fsync.ALWAYS) {
            flushRequests.accept(log);
            return Response.whenDurable(ok, log, endOffset);
        }
        if (log.flushDue(now)) {
            flushRequests.accept(log);
        }
        return ok;
    }

    private Response fetch(int correlationId, ByteBuffer body) throws IOException {
        String topic = Protocol.getString(body);
        int partition = body.getInt();
        long offset = body.getLong();
        int maxBytes = body.getInt();
        // Optional trailing field: a client that predates long polling sends none.
        int maxWaitMs = body.remaining() >= 4 ? body.getInt() : 0;

        PartitionLog log = resolve(topic, partition);
        if (log == null) {
            return unknown(correlationId, topic);
        }
        if (offset < 0 || maxBytes <= 0 || maxWaitMs < 0) {
            return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
        }

        int limit = Math.min(maxBytes, Protocol.MAX_FRAME_BYTES / 2);
        PartitionLog.FetchSlice slice = log.read(offset, limit);
        if (!slice.isEmpty() || maxWaitMs == 0) {
            return Response.fetch(correlationId, slice);
        }
        return Response.deferred(correlationId, new ParkedFetch(correlationId, log, offset, limit,
                System.currentTimeMillis() + Math.min(maxWaitMs, MAX_WAIT_MS)));
    }

    /**
     * A caught-up consumer's fetch, held until data arrives or the deadline passes.
     * Without it a tailing consumer has two bad options: spin on empty fetches and
     * burn a core on both ends, or sleep between them and add the sleep to every
     * message's latency. Kafka's {@code fetch.max.wait.ms} is the same idea.
     */
    private record ParkedFetch(int correlationId, PartitionLog log, long offset, int maxBytes, long deadlineMs)
            implements Response.Deferred {
        @Override
        public Response poll(long nowMs) throws IOException {
            try {
                PartitionLog.FetchSlice slice = log.read(offset, maxBytes);
                return !slice.isEmpty() || nowMs >= deadlineMs ? Response.fetch(correlationId, slice) : null;
            } catch (PartitionLog.OffsetOutOfRangeException e) {
                return Response.error(correlationId, Protocol.ERR_OFFSET_OUT_OF_RANGE);
            }
        }
    }

    private Response commitOffset(int correlationId, ByteBuffer body) throws IOException {
        String group = Protocol.getString(body);
        String topic = Protocol.getString(body);
        int partition = body.getInt();
        long offset = body.getLong();
        if (group == null || group.isEmpty() || offset < 0) {
            return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
        }
        if (resolve(topic, partition) == null) {
            return unknown(correlationId, topic);
        }
        long end = offsets.commit(group, topic, partition, offset);
        // A forgotten commit makes a consumer replay from zero after a power cut, so
        // a commit is acknowledged only once it is on the device, like ack=fsynced.
        flushRequests.accept(offsets.log());
        return Response.whenDurable(Response.of(correlationId, Protocol.ERR_NONE, null), offsets.log(), end);
    }

    private Response fetchOffset(int correlationId, ByteBuffer body) {
        String group = Protocol.getString(body);
        String topic = Protocol.getString(body);
        int partition = body.getInt();
        if (group == null || topic == null) {
            return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
        }
        ByteBuffer out = ByteBuffer.allocate(8);
        out.putLong(offsets.fetch(group, topic, partition)).flip();
        return Response.of(correlationId, Protocol.ERR_NONE, out);
    }

    private Response metadata(int correlationId) {
        List<String> names = topics.topicNames();
        int size = 4;
        for (String name : names) {
            size += Protocol.stringSize(name) + 4 + 8 * topics.partitionCount(name);
        }
        ByteBuffer out = ByteBuffer.allocate(size);
        out.putInt(names.size());
        for (String name : names) {
            Protocol.putString(out, name);
            int partitions = topics.partitionCount(name);
            out.putInt(partitions);
            for (int i = 0; i < partitions; i++) {
                PartitionLog log = topics.log(name, i);
                out.putLong(log == null ? -1L : log.endOffset());
            }
        }
        out.flip();
        return Response.of(correlationId, Protocol.ERR_NONE, out);
    }

    private PartitionLog resolve(String topic, int partition) {
        return topics.log(topic, partition);
    }

    private Response unknown(int correlationId, String topic) {
        return Response.error(correlationId,
                topics.exists(topic) ? Protocol.ERR_UNKNOWN_PARTITION : Protocol.ERR_UNKNOWN_TOPIC);
    }
}
