package dev.devansh.loglet.broker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.Records;

/**
 * The request handler driven with raw byte buffers: no sockets, no threads. Every
 * malformed shape a hostile or buggy client could send is answered with an error
 * code and never with an exception.
 */
class RequestHandlerTest {

    @TempDir
    File dir;

    private TopicRegistry topics;
    private OffsetStore offsets;
    private RequestHandler handler;

    @BeforeEach
    void open() throws IOException {
        topics = new TopicRegistry(dir, new LogConfig());
        offsets = new OffsetStore(dir);
        handler = new RequestHandler(topics, offsets, log -> {
            try {
                log.flush();
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
        topics.create("t", 1);
    }

    @AfterEach
    void close() throws IOException {
        offsets.close();
        topics.close();
    }

    private static ByteBuffer frame(short apiKey, Consumer<ByteBuffer> body) {
        ByteBuffer buf = ByteBuffer.allocate(1 << 16);
        buf.putShort(apiKey).putInt(42);
        body.accept(buf);
        return buf.flip();
    }

    private short errorOf(Response response) {
        ByteBuffer head = response.head.duplicate();
        head.getInt();
        assertEquals(42, head.getInt(), "the correlation id is echoed back");
        return head.getShort();
    }

    @Test
    @DisplayName("a null topic is an unknown topic, not a NullPointerException in the event loop")
    void nullTopic() {
        for (short api : new short[] {Protocol.API_PRODUCE, Protocol.API_FETCH}) {
            Response r = handler.handle(frame(api, b -> {
                b.putShort((short) -1).putInt(0);
                b.put(new byte[32]);
            }));
            assertEquals(Protocol.ERR_UNKNOWN_TOPIC, errorOf(r));
        }
        Response commit = handler.handle(frame(Protocol.API_COMMIT_OFFSET, b -> {
            Protocol.putString(b, "g");
            b.putShort((short) -1).putInt(0).putLong(1);
        }));
        assertEquals(Protocol.ERR_UNKNOWN_TOPIC, errorOf(commit));
    }

    @Test
    @DisplayName("length fields larger than the frame are rejected before anything is allocated")
    void hugeLengthsAreRejected() {
        Response hugeValue = handler.handle(frame(Protocol.API_PRODUCE, b -> {
            Protocol.putString(b, "t");
            b.putInt(0).put(Protocol.ACK_WRITTEN).putInt(1);
            b.putInt(-1).putInt(Integer.MAX_VALUE);
        }));
        assertEquals(Protocol.ERR_INVALID_REQUEST, errorOf(hugeValue));

        Response hugeKey = handler.handle(frame(Protocol.API_PRODUCE, b -> {
            Protocol.putString(b, "t");
            b.putInt(0).put(Protocol.ACK_WRITTEN).putInt(1);
            b.putInt(Integer.MAX_VALUE);
        }));
        assertEquals(Protocol.ERR_INVALID_REQUEST, errorOf(hugeKey));

        Response hugeCount = handler.handle(frame(Protocol.API_PRODUCE, b -> {
            Protocol.putString(b, "t");
            b.putInt(0).put(Protocol.ACK_WRITTEN).putInt(Integer.MAX_VALUE);
        }));
        assertEquals(Protocol.ERR_INVALID_REQUEST, errorOf(hugeCount));
    }

    @Test
    @DisplayName("a truncated body is a malformed request")
    void truncatedBody() {
        Response r = handler.handle(frame(Protocol.API_FETCH, b -> Protocol.putString(b, "t")));
        assertEquals(Protocol.ERR_INVALID_REQUEST, errorOf(r));
    }

    @Test
    @DisplayName("a frame too short for a correlation id cannot be answered")
    void tooShortToAnswer() {
        assertNull(handler.handle(ByteBuffer.wrap(new byte[] {0, 2, 0})));
    }

    @Test
    @DisplayName("internal topic names are reserved")
    void internalNamesAreReserved() {
        Response r = handler.handle(frame(Protocol.API_CREATE_TOPIC, b -> {
            Protocol.putString(b, "__offsets");
            b.putInt(1);
        }));
        assertEquals(Protocol.ERR_INVALID_REQUEST, errorOf(r));
    }

    @Test
    @DisplayName("an unknown api key gets its own error code")
    void unknownApi() {
        assertEquals(Protocol.ERR_UNSUPPORTED_API, errorOf(handler.handle(frame((short) 99, b -> { }))));
    }

    @Test
    @DisplayName("commits need a group and a non-negative offset")
    void commitValidation() {
        Response noGroup = handler.handle(frame(Protocol.API_COMMIT_OFFSET, b -> {
            b.putShort((short) -1);
            Protocol.putString(b, "t");
            b.putInt(0).putLong(1);
        }));
        assertEquals(Protocol.ERR_INVALID_REQUEST, errorOf(noGroup));

        Response negative = handler.handle(frame(Protocol.API_COMMIT_OFFSET, b -> {
            Protocol.putString(b, "g");
            Protocol.putString(b, "t");
            b.putInt(0).putLong(-5);
        }));
        assertEquals(Protocol.ERR_INVALID_REQUEST, errorOf(negative));
    }

    @Test
    @DisplayName("a record over the format limit is refused instead of written and lost on restart")
    void recordTooLarge() {
        int valueBytes = Records.MAX_RECORD_BYTES;
        ByteBuffer buf = ByteBuffer.allocate(valueBytes + 64);
        buf.putShort(Protocol.API_PRODUCE).putInt(42);
        Protocol.putString(buf, "t");
        buf.putInt(0).put(Protocol.ACK_WRITTEN).putInt(1);
        buf.putInt(-1).putInt(valueBytes);
        buf.position(buf.position() + valueBytes);
        assertEquals(Protocol.ERR_RECORD_TOO_LARGE, errorOf(handler.handle(buf.flip())));
    }
}
