package dev.devansh.loglet.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * The loglet wire protocol.
 *
 * <p>Every frame is length-prefixed so the reader never has to guess where a
 * message ends:
 *
 * <pre>
 *   frame    := int32 length | payload[length]
 *   request  := int16 apiKey | int32 correlationId | body
 *   response := int32 correlationId | int16 errorCode | body
 * </pre>
 *
 * <p>Big-endian throughout, which is what {@link ByteBuffer} does by default and
 * what every network protocol has done since the 1980s. Strings are int16 length
 * plus UTF-8 bytes; a length of -1 means null.
 *
 * <p>The protocol is deliberately request/response with a correlation id rather
 * than strictly ordered: it lets a client pipeline many in-flight requests on
 * one socket, which is where most of the throughput in the benchmark comes from.
 */
public final class Protocol {

    private Protocol() {
    }

    /** Guards against a malicious or buggy peer making us allocate a huge buffer. */
    public static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;

    // ---- API keys -------------------------------------------------------

    public static final short API_CREATE_TOPIC = 1;
    public static final short API_PRODUCE = 2;
    public static final short API_FETCH = 3;
    public static final short API_COMMIT_OFFSET = 4;
    public static final short API_FETCH_OFFSET = 5;
    public static final short API_METADATA = 6;

    // ---- Error codes ----------------------------------------------------

    public static final short ERR_NONE = 0;
    public static final short ERR_UNKNOWN_TOPIC = 1;
    public static final short ERR_UNKNOWN_PARTITION = 2;
    public static final short ERR_OFFSET_OUT_OF_RANGE = 3;
    public static final short ERR_TOPIC_EXISTS = 4;
    public static final short ERR_INVALID_REQUEST = 5;
    public static final short ERR_STORAGE = 6;
    public static final short ERR_UNSUPPORTED_API = 7;
    public static final short ERR_RECORD_TOO_LARGE = 8;
    public static final short ERR_INTERNAL = 9;

    public static String errorName(short code) {
        switch (code) {
            case ERR_NONE:
                return "none";
            case ERR_UNKNOWN_TOPIC:
                return "unknown topic";
            case ERR_UNKNOWN_PARTITION:
                return "unknown partition";
            case ERR_OFFSET_OUT_OF_RANGE:
                return "offset out of range";
            case ERR_TOPIC_EXISTS:
                return "topic already exists";
            case ERR_INVALID_REQUEST:
                return "malformed request";
            case ERR_STORAGE:
                return "storage failure";
            case ERR_UNSUPPORTED_API:
                return "unsupported api key";
            case ERR_RECORD_TOO_LARGE:
                return "record too large";
            case ERR_INTERNAL:
                return "internal broker error";
            default:
                return "error " + code;
        }
    }

    // ---- Ack modes (durability the producer asks for) -------------------

    /** Reply as soon as the bytes are in the page cache. Fastest, survives process crash only. */
    public static final byte ACK_WRITTEN = 0;
    /** Reply only after fsync. Survives machine power loss; costs an fsync per request. */
    public static final byte ACK_FSYNCED = 1;

    // ---- String helpers -------------------------------------------------

    public static void putString(ByteBuffer buf, String s) {
        if (s == null) {
            buf.putShort((short) -1);
            return;
        }
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("string too long: " + bytes.length);
        }
        buf.putShort((short) bytes.length);
        buf.put(bytes);
    }

    public static String getString(ByteBuffer buf) {
        short len = buf.getShort();
        if (len < 0) {
            return null;
        }
        if (len > buf.remaining()) {
            throw new IllegalArgumentException("string length " + len + " exceeds frame");
        }
        byte[] bytes = new byte[len];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static int stringSize(String s) {
        return 2 + (s == null ? 0 : s.getBytes(StandardCharsets.UTF_8).length);
    }
}
