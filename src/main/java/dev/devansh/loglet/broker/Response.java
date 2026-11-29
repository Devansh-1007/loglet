package dev.devansh.loglet.broker;

import java.nio.ByteBuffer;

import dev.devansh.loglet.storage.PartitionLog;

/**
 * A response waiting to go out on a connection.
 *
 * <p>Two shapes. Most responses are a single heap buffer. A fetch response is a
 * small header followed by a byte range of a segment file that is <em>never
 * read into the JVM</em> — {@link #slice} is handed to
 * {@code FileChannel.transferTo}, so the payload goes page cache to socket
 * inside the kernel.
 *
 * <p>{@link #transferred} exists because a non-blocking socket accepts whatever
 * it feels like: a 1 MiB fetch can go out in a dozen partial transfers, and the
 * event loop has to be able to put the response down and pick it up again when
 * the socket is writable.
 */
final class Response {

    final ByteBuffer head;
    final PartitionLog.FetchSlice slice;
    long transferred;

    private Response(ByteBuffer head, PartitionLog.FetchSlice slice) {
        this.head = head;
        this.slice = slice;
    }

    /** frame length | correlationId | errorCode | body */
    static Response of(int correlationId, short errorCode, ByteBuffer body) {
        int bodyLength = body == null ? 0 : body.remaining();
        ByteBuffer head = ByteBuffer.allocate(4 + 4 + 2 + bodyLength);
        head.putInt(4 + 2 + bodyLength);
        head.putInt(correlationId);
        head.putShort(errorCode);
        if (body != null) {
            head.put(body);
        }
        head.flip();
        return new Response(head, null);
    }

    static Response error(int correlationId, short errorCode) {
        return of(correlationId, errorCode, null);
    }

    /**
     * A fetch response: header in the heap, records straight off the disk.
     * Body layout is {@code int64 highWatermark | int32 byteCount | bytes}.
     */
    static Response fetch(int correlationId, PartitionLog.FetchSlice slice) {
        ByteBuffer head = ByteBuffer.allocate(4 + 4 + 2 + 8 + 4);
        head.putInt(4 + 2 + 8 + 4 + slice.length());
        head.putInt(correlationId);
        head.putShort(dev.devansh.loglet.protocol.Protocol.ERR_NONE);
        head.putLong(slice.highWatermark());
        head.putInt(slice.length());
        head.flip();
        return new Response(head, slice.length() == 0 ? null : slice);
    }

    boolean isComplete() {
        return !head.hasRemaining() && (slice == null || transferred >= slice.length());
    }
}
