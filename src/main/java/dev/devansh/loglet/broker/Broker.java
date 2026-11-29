package dev.devansh.loglet.broker;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

import dev.devansh.loglet.storage.LogConfig;

/**
 * The broker: one thread, one selector, N sockets.
 *
 * <p>The event loop is single-threaded on purpose. A partition has one writer by
 * definition, so a thread pool would spend its time contending on the same log
 * and then have to re-serialise appends anyway. One thread that never blocks
 * beats four that fight, and it removes an entire category of bug: nothing in
 * {@link Connection}, {@link RequestHandler} or the read path needs a lock.
 *
 * <p><b>The honest caveat:</b> with {@code fsync=ALWAYS}, or an ack mode that
 * demands a flush, the loop <em>does</em> block on the device for the duration of
 * that fsync, and every other connection waits. The benchmark reports that cost
 * rather than hiding it. Fixing it properly means handing appends to a small io
 * pool and completing responses asynchronously — the protocol already carries a
 * correlation id per request precisely so responses may come back out of order,
 * so that change is contained to this class.
 *
 * <p>{@code TCP_NODELAY} is set on accepted sockets: this is a request/response
 * protocol with small headers, and Nagle's algorithm would sit on a 40-byte
 * response waiting for company, adding tens of milliseconds to p99 for nothing.
 */
public final class Broker implements AutoCloseable {

    private final File dataDirectory;
    private final LogConfig logConfig;
    private final int requestedPort;

    private ServerSocketChannel serverChannel;
    private Selector selector;
    private TopicRegistry topics;
    private OffsetStore offsets;
    private RequestHandler handler;

    private volatile boolean running;
    private Thread loopThread;
    private final CountDownLatch started = new CountDownLatch(1);
    private volatile int boundPort = -1;

    public Broker(File dataDirectory, int port, LogConfig logConfig) {
        this.dataDirectory = dataDirectory;
        this.requestedPort = port;
        this.logConfig = logConfig;
    }

    /** Bind, recover the logs, and start the event loop on its own thread. */
    public void start() throws IOException {
        topics = new TopicRegistry(dataDirectory, logConfig);
        offsets = new OffsetStore(dataDirectory);
        handler = new RequestHandler(topics, offsets);

        selector = Selector.open();
        serverChannel = ServerSocketChannel.open();
        serverChannel.configureBlocking(false);
        serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        serverChannel.bind(new InetSocketAddress(requestedPort), 128);
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);
        boundPort = serverChannel.socket().getLocalPort();

        running = true;
        loopThread = new Thread(this::loop, "loglet-io");
        loopThread.setDaemon(false);
        loopThread.start();
        started.countDown();
    }

    /** Port actually bound — useful when you start on port 0 in a test. */
    public int port() {
        return boundPort;
    }

    public void awaitStarted() throws InterruptedException {
        started.await();
    }

    private void loop() {
        try {
            while (running) {
                if (selector.select(500) == 0) {
                    continue;
                }
                Set<SelectionKey> keys = selector.selectedKeys();
                Iterator<SelectionKey> it = keys.iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    if (!key.isValid()) {
                        continue;
                    }
                    try {
                        if (key.isAcceptable()) {
                            accept();
                            continue;
                        }
                        Connection connection = (Connection) key.attachment();
                        if (key.isReadable() && !connection.readAndDispatch(handler)) {
                            connection.close();
                            continue;
                        }
                        if (key.isValid() && key.isWritable()) {
                            connection.writeReady();
                        }
                    } catch (IOException | RuntimeException e) {
                        // One bad client must never take the broker down: whatever it
                        // did costs its own connection and nothing else.
                        // A failed accept (EMFILE, a reset during the handshake) is
                        // transient; cancelling the listening key would stop the
                        // broker accepting anyone ever again.
                        if (key.attachment() instanceof Connection connection) {
                            connection.close();
                        } else {
                            System.err.println("loglet: accept failed: " + e);
                        }
                    }
                }
            }
        } catch (Throwable t) {
            if (running) {
                System.err.println("loglet: event loop died: " + t);
                t.printStackTrace();
            }
        }
    }

    private void accept() throws IOException {
        SocketChannel channel = serverChannel.accept();
        if (channel == null) {
            return;
        }
        channel.configureBlocking(false);
        channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
        SelectionKey key = channel.register(selector, SelectionKey.OP_READ);
        key.attach(new Connection(channel, key));
    }

    /**
     * Stop accepting, flush every log, and close. Ordering matters: sockets first
     * so no new appends arrive, then logs, so the last thing that happens on disk
     * is a clean flush and recovery on the next start finds nothing to truncate.
     */
    @Override
    public void close() throws IOException {
        running = false;
        if (selector != null) {
            selector.wakeup();
        }
        if (loopThread != null) {
            try {
                loopThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (selector != null) {
            for (SelectionKey key : selector.keys()) {
                Object attachment = key.attachment();
                if (attachment instanceof Connection) {
                    ((Connection) attachment).close();
                }
            }
            selector.close();
        }
        if (offsets != null) {
            offsets.close();
        }
        if (topics != null) {
            topics.close();
        }
    }
}
