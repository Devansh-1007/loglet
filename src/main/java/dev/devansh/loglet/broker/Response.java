package dev.devansh.loglet.broker;

import java.io.IOException;
import java.nio.ByteBuffer;

import dev.devansh.loglet.protocol.Protocol;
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
 * <p>Either shape may be <b>deferred</b>: known to be needed, not yet sendable. A
 * produce acknowledged only once durable waits for the flusher to fsync past its
 * last offset; a long-poll fetch waits for data or its deadline. A deferred
 * response holds its place in the connection's outbox, so responses on one
 * connection still go out in request order — the same guarantee Kafka gives —
 * while the event loop moves on to every other connection.
 *
 * <p>{@link #transferred} exists because a non-blocking socket accepts whatever
 * it feels like: a 1 MiB fetch can go out in a dozen partial transfers, and the
 * event loop has to be able to put the response down and pick it up again when
 * the socket is writable.
 */
final class Response {

    /** Something that will become a response: a durable ack, or a parked fetch. */
    interface Deferred {
        /** @return the response to send now, or null to keep waiting */
        Response poll(long nowMs) throws IOException;

        /** When to stop waiting and call {@link #poll} regardless; {@code Long.MAX_VALUE} for never. */
        long deadlineMs();
    }

    final int correlationId;
    ByteBuffer head;
    PartitionLog.FetchSlice slice;
    long transferred;
    private Deferred deferred;

    private Response(int correlationId, ByteBuffer head, PartitionLog.FetchSlice slice) {
        this.correlationId = correlationId;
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
        return new Response(correlationId, head, null);
    }

    static Response error(int correlationId, short errorCode) {
        return of(correlationId, errorCode, null);
    }

    /** Out of range, with the range: {@code int64 logStartOffset | int64 logEndOffset}, so the client can reset. */
    static Response outOfRange(int correlationId, PartitionLog.OffsetOutOfRangeException e) {
        ByteBuffer body = ByteBuffer.allocate(16).putLong(e.logStartOffset).putLong(e.logEndOffset).flip();
        return of(correlationId, Protocol.ERR_OFFSET_OUT_OF_RANGE, body);
    }

    /**
     * A fetch response: header in the heap, records straight off the disk.
     * Body layout is {@code int64 highWatermark | int64 logStartOffset | int32 byteCount | bytes}.
     */
    static Response fetch(int correlationId, PartitionLog.FetchSlice slice) {
        ByteBuffer head = ByteBuffer.allocate(4 + 4 + 2 + 8 + 8 + 4);
        head.putInt(4 + 2 + 8 + 8 + 4 + slice.length());
        head.putInt(correlationId);
        head.putShort(Protocol.ERR_NONE);
        head.putLong(slice.highWatermark());
        head.putLong(slice.logStartOffset());
        head.putInt(slice.length());
        head.flip();
        return new Response(correlationId, head, slice.isEmpty() ? null : slice);
    }

    static Response deferred(int correlationId, Deferred deferred) {
        Response response = new Response(correlationId, null, null);
        response.deferred = deferred;
        return response;
    }

    /**
     * {@code success}, but only once every offset below {@code offset} is on the
     * device. If the fsync fails the client gets {@code ERR_STORAGE} instead —
     * never a success for data that may not exist after a power cut.
     */
    static Response whenDurable(Response success, PartitionLog log, long offset) {
        Deferred wait = new Deferred() {
            @Override
            public Response poll(long nowMs) {
                if (log.failure() != null) {
                    return error(success.correlationId, Protocol.ERR_STORAGE);
                }
                return log.durableOffset() >= offset ? success : null;
            }

            @Override
            public long deadlineMs() {
                return Long.MAX_VALUE;
            }
        };
        return deferred(success.correlationId, wait);
    }

    boolean isDeferred() {
        return deferred != null;
    }

    long deadlineMs() {
        return deferred == null ? Long.MAX_VALUE : deferred.deadlineMs();
    }

    /** Resolve a deferred response if it can be; true once there are bytes to send. */
    boolean ready(long nowMs) throws IOException {
        if (deferred == null) {
            return true;
        }
        Response done = deferred.poll(nowMs);
        if (done == null) {
            return false;
        }
        head = done.head;
        slice = done.slice;
        deferred = null;
        return true;
    }

    boolean isComplete() {
        return deferred == null && !head.hasRemaining() && (slice == null || transferred >= slice.length());
    }
}
