package dev.devansh.loglet.broker;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Set;

import dev.devansh.loglet.protocol.Protocol;

/**
 * One client socket and the state needed to talk to it without blocking.
 *
 * <p>Everything here exists because TCP is a byte stream, not a message stream.
 * A single {@code read()} may deliver half a request, three requests, or two and
 * a half; a single {@code write()} may accept 8 KiB of a 1 MiB response. So a
 * connection owns:
 *
 * <ul>
 *   <li>a read buffer that accumulates bytes until a whole length-prefixed frame
 *       is present, and grows if a client legitimately sends a bigger one;
 *   <li>an outbox of responses in request order, each of which remembers how much
 *       of itself has gone out, and any of which may still be waiting (for an
 *       fsync or for data) before it can go out at all.
 * </ul>
 *
 * <p><b>Backpressure.</b> A client that pipelines requests without reading the
 * responses would otherwise grow the outbox without bound. Past
 * {@link #MAX_QUEUED_RESPONSES} the connection stops reading — complete frames
 * already buffered stay buffered — and TCP flow control pushes back on the
 * client. Reading resumes as the outbox drains.
 *
 * <p>All of it is touched only by the broker's event-loop thread, so none of it
 * is synchronised — the concurrency model is "one thread owns the sockets", and
 * the cheapest lock is the one you never take.
 */
final class Connection {

    static final int MAX_QUEUED_RESPONSES = 256;
    private static final int INITIAL_READ_BUFFER = 32 * 1024;

    private final SocketChannel channel;
    private final SelectionKey key;
    private final RequestHandler handler;
    private final Set<Connection> waiting;
    private final Deque<Response> outbox = new ArrayDeque<>();

    /** Always in write mode between calls: position is the end of the buffered bytes. */
    private ByteBuffer readBuffer = ByteBuffer.allocate(INITIAL_READ_BUFFER);
    private boolean socketFull;
    private boolean inputClosed;
    private boolean closed;

    Connection(SocketChannel channel, SelectionKey key, RequestHandler handler, Set<Connection> waiting) {
        this.channel = channel;
        this.key = key;
        this.handler = handler;
        this.waiting = waiting;
    }

    SocketChannel channel() {
        return channel;
    }

    boolean isClosed() {
        return closed;
    }

    /** Deadline of the response holding up this connection, if it is waiting on one. */
    long deadlineMs() {
        Response head = outbox.peekFirst();
        return head == null ? Long.MAX_VALUE : head.deadlineMs();
    }

    /**
     * Read whatever is available, answer every complete frame, and write as much
     * of the answers as the socket takes right now.
     *
     * <p>A peer that half-closes after sending (shutdown of its output) still
     * gets every answer: the connection closes once the outbox is empty.
     */
    void onReadable(long nowMs) throws IOException {
        if (channel.read(readBuffer) < 0) {
            inputClosed = true;
        }
        service(nowMs);
    }

    /**
     * Make all the progress possible without blocking: dispatch buffered frames,
     * resolve deferred responses, write. Called on readability, writability, and
     * whenever something this connection is waiting on may have happened.
     */
    void service(long nowMs) throws IOException {
        while (true) {
            dispatch();
            boolean drained = drain(nowMs);
            // Go round again only if the outbox emptied and a whole frame that
            // backpressure held back is still buffered. Nothing else will wake this
            // connection for it: the client sent it long ago and is now waiting.
            if (!drained || !hasBufferedFrame()) {
                break;
            }
        }
        if (inputClosed && outbox.isEmpty()) {
            close();
            return;
        }
        updateInterest();
    }

    private boolean hasBufferedFrame() {
        return readBuffer.position() >= 4 && readBuffer.position() >= 4L + readBuffer.getInt(0);
    }

    /** Hand complete frames to the handler, up to the outbox limit. */
    private void dispatch() throws IOException {
        readBuffer.flip();
        try {
            while (outbox.size() < MAX_QUEUED_RESPONSES && readBuffer.remaining() >= 4) {
                int frameStart = readBuffer.position();
                int length = readBuffer.getInt(frameStart);
                if (length <= 0 || length > Protocol.MAX_FRAME_BYTES) {
                    throw new IOException("bogus frame length " + length + " - closing connection");
                }
                if (readBuffer.remaining() < 4 + length) {
                    break;
                }

                // Hand the handler a view of exactly this frame so it cannot read
                // into the next one even if the request body is malformed.
                ByteBuffer frame = readBuffer.slice(frameStart + 4, length);
                readBuffer.position(frameStart + 4 + length);

                Response response = handler.handle(frame);
                if (response == null) {
                    // Too short to carry a correlation id, so it cannot be answered.
                    // Dropping it silently would leave the client waiting forever.
                    throw new IOException("frame too short to answer - closing connection");
                }
                outbox.addLast(response);
            }
        } finally {
            readBuffer.compact();
        }
        growIfNeeded();
    }

    /** Grow only when a real frame demands it — steady state never reallocates. */
    private void growIfNeeded() {
        if (readBuffer.position() < 4) {
            return;
        }
        long needed = 4L + readBuffer.getInt(0);
        if (needed > readBuffer.capacity() && needed <= 4L + Protocol.MAX_FRAME_BYTES) {
            ByteBuffer bigger = ByteBuffer.allocate((int) needed);
            readBuffer.flip();
            bigger.put(readBuffer);
            readBuffer = bigger;
        }
    }

    /**
     * Write as much of the outbox as the socket will take, in order, stopping at a
     * response that is still waiting.
     *
     * @return true if the outbox is now empty
     */
    private boolean drain(long nowMs) throws IOException {
        socketFull = false;
        while (!outbox.isEmpty()) {
            Response response = outbox.peekFirst();
            if (!response.ready(nowMs)) {
                waiting.add(this);
                return false;
            }

            if (response.head.hasRemaining()) {
                channel.write(response.head);
                if (response.head.hasRemaining()) {
                    socketFull = true;
                    return false;
                }
            }

            if (response.slice != null) {
                while (response.transferred < response.slice.length()) {
                    long sent = response.slice.segment().transferTo(
                            response.slice.position() + response.transferred,
                            response.slice.length() - response.transferred,
                            channel);
                    if (sent <= 0) {
                        socketFull = true;
                        return false;
                    }
                    response.transferred += sent;
                }
            }
            outbox.removeFirst();
        }
        waiting.remove(this);
        return true;
    }

    /**
     * Ask for writability only while bytes are stuck behind a full socket — leaving
     * OP_WRITE registered otherwise turns the event loop into a busy loop that
     * burns a core — and for readability only while the outbox has room.
     */
    private void updateInterest() {
        if (!key.isValid()) {
            return;
        }
        int ops = 0;
        if (!inputClosed && outbox.size() < MAX_QUEUED_RESPONSES) {
            ops |= SelectionKey.OP_READ;
        }
        if (socketFull) {
            ops |= SelectionKey.OP_WRITE;
        }
        if (key.interestOps() != ops) {
            key.interestOps(ops);
        }
    }

    void close() {
        closed = true;
        waiting.remove(this);
        outbox.clear();
        key.cancel();
        try {
            channel.close();
        } catch (IOException ignored) {
            // closing a broken socket failing is not interesting
        }
    }
}
