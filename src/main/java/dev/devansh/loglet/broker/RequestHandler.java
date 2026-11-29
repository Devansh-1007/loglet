package dev.devansh.loglet.broker;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import dev.devansh.loglet.protocol.Protocol;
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
 */
final class RequestHandler {

    private final TopicRegistry topics;
    private final OffsetStore offsets;

    RequestHandler(TopicRegistry topics, OffsetStore offsets) {
        this.topics = topics;
        this.offsets = offsets;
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

        long baseOffset = log.append(records);
        // ACK_FSYNCED costs a device round trip; the producer chooses per request
        // whether it is buying durability or throughput.
        if (ackMode == Protocol.ACK_FSYNCED) {
            log.flush();
        }

        ByteBuffer out = ByteBuffer.allocate(16);
        out.putLong(baseOffset).putLong(log.endOffset()).flip();
        return Response.of(correlationId, Protocol.ERR_NONE, out);
    }

    private Response fetch(int correlationId, ByteBuffer body) throws IOException {
        String topic = Protocol.getString(body);
        int partition = body.getInt();
        long offset = body.getLong();
        int maxBytes = body.getInt();

        PartitionLog log = resolve(topic, partition);
        if (log == null) {
            return unknown(correlationId, topic);
        }
        if (offset < 0 || maxBytes <= 0) {
            return Response.error(correlationId, Protocol.ERR_INVALID_REQUEST);
        }

        PartitionLog.FetchSlice slice = log.read(offset, Math.min(maxBytes, Protocol.MAX_FRAME_BYTES / 2));
        return Response.fetch(correlationId, slice);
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
        offsets.commit(group, topic, partition, offset);
        return Response.of(correlationId, Protocol.ERR_NONE, null);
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
