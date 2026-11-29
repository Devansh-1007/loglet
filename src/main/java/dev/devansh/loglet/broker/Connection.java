package dev.devansh.loglet.broker;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Deque;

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
 *   <li>an outbox of responses, each of which remembers how much of itself has
 *       gone out.
 * </ul>
 *
 * <p>All of it is touched only by the broker's event-loop thread, so none of it
 * is synchronised — the concurrency model is "one thread owns the sockets", and
 * the cheapest lock is the one you never take.
 */
final class Connection {

    private static final int INITIAL_READ_BUFFER = 32 * 1024;

    private final SocketChannel channel;
    private final SelectionKey key;
    private final Deque<Response> outbox = new ArrayDeque<>();

    private ByteBuffer readBuffer = ByteBuffer.allocate(INITIAL_READ_BUFFER);
    private int frameBytesNeeded;
    private boolean closed;

    Connection(SocketChannel channel, SelectionKey key) {
        this.channel = channel;
        this.key = key;
    }

    SocketChannel channel() {
        return channel;
    }

    boolean isClosed() {
        return closed;
    }

    /**
     * Read whatever is available and hand every complete frame to the handler.
     *
     * @return false if the peer closed the connection
     */
    boolean readAndDispatch(RequestHandler handler) throws IOException {
        int read = channel.read(readBuffer);
        if (read < 0) {
            return false;
        }
        if (read == 0) {
            return true;
        }

        readBuffer.flip();
        try {
            while (true) {
                if (readBuffer.remaining() < 4) {
                    break;
                }
                int frameStart = readBuffer.position();
                int length = readBuffer.getInt();
                if (length <= 0 || length > Protocol.MAX_FRAME_BYTES) {
                    throw new IOException("bogus frame length " + length + " - closing connection");
                }
                if (readBuffer.remaining() < length) {
                    readBuffer.position(frameStart);
                    frameBytesNeeded = length + 4;
                    break;
                }

                // Hand the handler a view of exactly this frame so it cannot read
                // into the next one even if the request body is malformed.
                int savedLimit = readBuffer.limit();
                readBuffer.limit(readBuffer.position() + length);
                ByteBuffer frame = readBuffer.slice();
                readBuffer.position(readBuffer.limit());
                readBuffer.limit(savedLimit);

                Response response = handler.handle(frame);
                if (response == null) {
                    // Too short to carry a correlation id, so it cannot be answered.
                    // Dropping it silently would leave the client waiting forever.
                    throw new IOException("frame too short to answer - closing connection");
                }
                enqueue(response);
            }
        } finally {
            readBuffer.compact();
            growIfNeeded();
        }
        return true;
    }

    /** Grow only when a real frame demands it — steady state never reallocates. */
    private void growIfNeeded() {
        if (frameBytesNeeded > readBuffer.capacity()) {
            ByteBuffer bigger = ByteBuffer.allocate(frameBytesNeeded);
            readBuffer.flip();
            bigger.put(readBuffer);
            readBuffer = bigger;
            frameBytesNeeded = 0;
        }
    }

    void enqueue(Response response) {
        if (response == null) {
            return;
        }
        outbox.addLast(response);
        if (key.isValid()) {
            key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
        }
    }

    /**
     * Drain as much of the outbox as the socket will take, then stop asking to be
     * told about writability — leaving OP_WRITE registered with an empty outbox
     * is how you turn an event loop into a busy loop that burns a core.
     */
    void writeReady() throws IOException {
        while (!outbox.isEmpty()) {
            Response response = outbox.peekFirst();

            if (response.head.hasRemaining()) {
                channel.write(response.head);
                if (response.head.hasRemaining()) {
                    return;                                   // socket full; resume later
                }
            }

            if (response.slice != null) {
                while (response.transferred < response.slice.length()) {
                    long sent = response.slice.segment().transferTo(
                            response.slice.position() + response.transferred,
                            response.slice.length() - response.transferred,
                            channel);
                    if (sent <= 0) {
                        return;                               // socket full
                    }
                    response.transferred += sent;
                }
            }
            outbox.removeFirst();
        }

        if (key.isValid()) {
            key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
        }
    }

    void close() {
        closed = true;
        key.cancel();
        try {
            channel.close();
        } catch (IOException ignored) {
            // closing a broken socket failing is not interesting
        }
    }
}
