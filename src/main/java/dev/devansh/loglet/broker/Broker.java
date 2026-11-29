package dev.devansh.loglet.broker;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Segment;

/**
 * The broker: one I/O thread, one selector, N sockets — plus one thread that
 * fsyncs and one that expires old data, neither of which ever touches a socket.
 *
 * <pre>
 *   loglet-io          accept, read, parse, append, read-resolve, write
 *                      (never blocks: no fsync, no sleeping, no lock held long)
 *   loglet-flusher     fsync, then wake loglet-io to release durable acks
 *   loglet-housekeeping  retention, offsets compaction, delayed file deletes
 * </pre>
 *
 * <p>The I/O loop is single-threaded on purpose. A partition has one writer by
 * definition, so a thread pool would spend its time contending on the same log
 * and then have to re-serialise appends anyway. One thread that never blocks
 * beats four that fight, and it removes an entire category of bug: nothing in
 * {@link Connection}, {@link RequestHandler} or the read path needs a lock.
 *
 * <p>Earlier versions paid for that with the honest caveat that an fsync blocked
 * the loop, so one producer asking for durability stalled every other connection.
 * The fsync now lives on {@link Flusher}: a request that needs durability leaves a
 * deferred response in its connection's outbox and the loop moves on. Responses
 * on one connection still leave in request order; across connections they leave
 * in whatever order their conditions are met.
 *
 * <p>{@code TCP_NODELAY} is set on accepted sockets: this is a request/response
 * protocol with small headers, and Nagle's algorithm would sit on a 40-byte
 * response waiting for company, adding tens of milliseconds to p99 for nothing.
 */
public final class Broker implements AutoCloseable {

    private static final long IDLE_SELECT_MS = 500;
    /** fsync is device-bound, not CPU-bound: this is queue depth, not cores. */
    private static final int FSYNC_THREADS = 8;

    private final File dataDirectory;
    private final LogConfig logConfig;
    private final int requestedPort;

    private ServerSocketChannel serverChannel;
    private Selector selector;
    private TopicRegistry topics;
    private OffsetStore offsets;
    private RequestHandler handler;
    private Flusher flusher;
    private ScheduledExecutorService housekeeping;
    private final ConcurrentLinkedQueue<Segment> pendingDeletes = new ConcurrentLinkedQueue<>();
    /** Connections whose next response is deferred; re-checked every loop iteration. */
    private final Set<Connection> waiting = new HashSet<>();

    private volatile boolean running;
    private Thread loopThread;
    private final CountDownLatch started = new CountDownLatch(1);
    private volatile int boundPort = -1;

    public Broker(File dataDirectory, int port, LogConfig logConfig) {
        this.dataDirectory = dataDirectory;
        this.requestedPort = port;
        this.logConfig = logConfig;
    }

    /** Recover the logs, bind, and start the event loop and its helpers. */
    public void start() throws IOException {
        topics = new TopicRegistry(dataDirectory, logConfig);
        offsets = new OffsetStore(dataDirectory, logConfig.copy().segmentBytes(8L * 1024 * 1024));

        selector = Selector.open();
        flusher = new Flusher(this::allLogs, Math.min(logConfig.flushIntervalMs, 100), FSYNC_THREADS,
                selector::wakeup, System.err::println);
        handler = new RequestHandler(topics, offsets, flusher::request);

        serverChannel = ServerSocketChannel.open();
        serverChannel.configureBlocking(false);
        serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        serverChannel.bind(new InetSocketAddress(requestedPort), 128);
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);
        boundPort = serverChannel.socket().getLocalPort();

        flusher.start();
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "loglet-housekeeping");
            t.setDaemon(true);
            return t;
        });
        // Shut down without interrupting: an interrupt inside FileChannel.force()
        // closes the channel. Pending delayed deletes are dropped and done in close().
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        executor.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
        housekeeping = executor;
        housekeeping.scheduleWithFixedDelay(this::housekeep, logConfig.retentionCheckIntervalMs,
                logConfig.retentionCheckIntervalMs, TimeUnit.MILLISECONDS);

        running = true;
        loopThread = new Thread(this::loop, "loglet-io");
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

    /** fsyncs performed so far; with group commit this is far fewer than durable acks. */
    public long fsyncCount() {
        return flusher.fsyncCount();
    }

    private Collection<PartitionLog> allLogs() {
        List<PartitionLog> all = topics.allLogs();
        all.add(offsets.log());
        return all;
    }

    // ---- event loop -----------------------------------------------------

    private void loop() {
        try {
            while (running) {
                selector.select(selectTimeout());
                long now = System.currentTimeMillis();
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
                        if (key.isReadable() && !connection.onReadable(now)) {
                            connection.close();
                            continue;
                        }
                        if (key.isValid() && key.isWritable()) {
                            connection.service(now);
                        }
                    } catch (IOException | RuntimeException e) {
                        // One bad client must never take the broker down: whatever it
                        // did costs its own connection and nothing else. A failed
                        // accept (EMFILE, a reset during the handshake) is transient;
                        // cancelling the listening key would stop the broker
                        // accepting anyone ever again.
                        if (key.attachment() instanceof Connection connection) {
                            connection.close();
                        } else {
                            System.err.println("loglet: accept failed: " + e);
                        }
                    }
                }
                serviceWaiting(System.currentTimeMillis());
            }
        } catch (Throwable t) {
            if (running) {
                System.err.println("loglet: event loop died: " + t);
                t.printStackTrace();
            }
        }
    }

    /**
     * Give every connection with a deferred response a chance to send it: the
     * flusher may have made an ack durable, an append may have given a parked
     * fetch its data, or a long poll may have reached its deadline.
     */
    private void serviceWaiting(long now) {
        if (waiting.isEmpty()) {
            return;
        }
        for (Connection connection : new ArrayList<>(waiting)) {
            try {
                connection.service(now);
            } catch (IOException | RuntimeException e) {
                connection.close();
            }
        }
    }

    /**
     * Sleep until a socket is ready, the flusher calls wakeup(), or the nearest
     * long-poll deadline — whichever is first.
     */
    private long selectTimeout() {
        long nearest = Long.MAX_VALUE;
        for (Connection connection : waiting) {
            nearest = Math.min(nearest, connection.deadlineMs());
        }
        if (nearest == Long.MAX_VALUE) {
            return IDLE_SELECT_MS;
        }
        return Math.max(1, Math.min(IDLE_SELECT_MS, nearest - System.currentTimeMillis()));
    }

    private void accept() throws IOException {
        SocketChannel channel = serverChannel.accept();
        if (channel == null) {
            return;
        }
        channel.configureBlocking(false);
        channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
        SelectionKey key = channel.register(selector, SelectionKey.OP_READ);
        key.attach(new Connection(channel, key, handler, waiting));
    }

    // ---- housekeeping ---------------------------------------------------

    /**
     * Expire old segments, compact the offsets log, and finish deletions whose
     * grace period is over. Runs on its own thread; everything it touches is
     * guarded by the log's monitor, so it never races an append or a fetch.
     */
    void housekeep() {
        long now = System.currentTimeMillis();
        try {
            for (PartitionLog log : topics.allLogs()) {
                scheduleDelete(log.applyRetention(now));
            }
            scheduleDelete(offsets.compact());
        } catch (IOException | RuntimeException e) {
            System.err.println("loglet: housekeeping failed: " + e);
        }
    }

    private void scheduleDelete(List<Segment> removed) {
        for (Segment segment : removed) {
            pendingDeletes.add(segment);
            housekeeping.schedule(() -> deleteNow(segment), logConfig.fileDeleteDelayMs, TimeUnit.MILLISECONDS);
        }
    }

    private void deleteNow(Segment segment) {
        if (!pendingDeletes.remove(segment)) {
            return;
        }
        try {
            segment.delete();
        } catch (IOException e) {
            System.err.println("loglet: " + e.getMessage());
        }
    }

    /**
     * Stop accepting, stop the helpers, flush every log, and close. Ordering
     * matters: sockets first so no new appends arrive, then the helper threads,
     * then the logs, so the last thing that happens on disk is a clean flush and
     * a recovery point at the end of every log.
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
                if (key.attachment() instanceof Connection connection) {
                    connection.close();
                }
            }
            selector.close();
        }
        if (housekeeping != null) {
            housekeeping.shutdown();
            try {
                housekeeping.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            Segment segment;
            while ((segment = pendingDeletes.poll()) != null) {
                try {
                    segment.delete();
                } catch (IOException e) {
                    System.err.println("loglet: " + e.getMessage());
                }
            }
        }
        if (flusher != null) {
            flusher.close();
        }
        if (offsets != null) {
            offsets.close();
        }
        if (topics != null) {
            topics.close();
        }
    }
}
