package dev.devansh.loglet.broker;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

import dev.devansh.loglet.storage.PartitionLog;

/**
 * The only place fsync is called, which is what keeps the event loop from ever
 * waiting on the device.
 *
 * <p>The event loop appends, then drops the log into {@link #request} and moves
 * on; a response that must be durable is parked in its connection's outbox. The
 * flusher thread drains every request that arrived since its last round, flushes
 * each distinct log once, and wakes the event loop to release whichever responses
 * are now covered.
 *
 * <p>That is <b>group commit</b>, and it falls out of the structure rather than
 * being tuned in: while one fsync is in flight, every durable append from every
 * connection queues behind it, and the next round covers all of them with a
 * single fsync per log. The slower the device, the bigger the groups — so
 * throughput under {@code ack=fsynced} degrades far more gently than
 * one-fsync-per-request. PostgreSQL's WAL and MySQL's binlog commit the same way.
 * Unlike PostgreSQL's {@code commit_delay}, there is no deliberate wait: a group
 * is whatever accumulated during the previous round.
 *
 * <p>Different logs are different files, and one fsync cannot cover two files.
 * So a round flushes its logs <b>in parallel</b> on a small pool: an NVMe device
 * has deep queues, and ext4's journal folds concurrent fsyncs into one commit,
 * so eight partitions cost little more than one instead of eight times as much.
 *
 * <p>It also enforces the time half of the {@code BATCH} policy: every tick it
 * asks each log whether its oldest unflushed append is older than
 * {@code flushIntervalMs}.
 */
final class Flusher implements AutoCloseable {

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition signal = lock.newCondition();
    private Set<PartitionLog> requested = new LinkedHashSet<>();

    private final Supplier<Collection<PartitionLog>> logs;
    private final Runnable onFlushed;
    private final Consumer<String> warn;
    private final long tickMs;
    private final Thread thread;
    private final ExecutorService pool;
    private final LongAdder fsyncs = new LongAdder();
    private final LongAdder rounds = new LongAdder();
    private volatile boolean running = true;

    Flusher(Supplier<Collection<PartitionLog>> logs, long tickMs, int parallelism, Runnable onFlushed,
            Consumer<String> warn) {
        this.logs = logs;
        this.tickMs = Math.max(1, tickMs);
        this.onFlushed = onFlushed;
        this.warn = warn;
        this.thread = new Thread(this::run, "loglet-flusher");
        this.thread.setDaemon(true);
        int threads = Math.max(1, parallelism);
        this.pool = new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), r -> {
                    Thread t = new Thread(r, "loglet-fsync");
                    t.setDaemon(true);
                    return t;
                });
    }

    void start() {
        thread.start();
    }

    /** Ask for {@code log} to be flushed soon. Never waits on I/O; duplicates coalesce. */
    void request(PartitionLog log) {
        lock.lock();
        try {
            if (requested.add(log) && requested.size() == 1) {
                signal.signal();
            }
        } finally {
            lock.unlock();
        }
    }

    long fsyncCount() {
        return fsyncs.sum();
    }

    long roundCount() {
        return rounds.sum();
    }

    private void run() {
        long nextTick = System.currentTimeMillis() + tickMs;
        while (running) {
            Set<PartitionLog> batch;
            lock.lock();
            try {
                long wait = nextTick - System.currentTimeMillis();
                while (running && requested.isEmpty() && wait > 0) {
                    signal.awaitNanos(TimeUnit.MILLISECONDS.toNanos(wait));
                    wait = nextTick - System.currentTimeMillis();
                }
                batch = requested;
                requested = new LinkedHashSet<>();
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            if (!running) {
                return;
            }

            long now = System.currentTimeMillis();
            if (now >= nextTick) {
                for (PartitionLog log : logs.get()) {
                    if (log.flushDue(now)) {
                        batch.add(log);
                    }
                }
                nextTick = now + tickMs;
            }
            if (batch.isEmpty()) {
                continue;
            }
            flushAll(batch);
            rounds.increment();
            onFlushed.run();
        }
    }

    private void flushAll(Set<PartitionLog> batch) {
        if (batch.size() == 1) {
            flushOne(batch.iterator().next());
            return;
        }
        List<Future<?>> pending = new ArrayList<>(batch.size());
        for (PartitionLog log : batch) {
            pending.add(pool.submit(() -> flushOne(log)));
        }
        for (Future<?> future : pending) {
            try {
                future.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException e) {
                warn.accept("loglet: flush task failed: " + e.getCause());
            }
        }
    }

    private void flushOne(PartitionLog log) {
        long before = log.durableOffset();
        try {
            if (log.flush() != before) {
                fsyncs.increment();
            }
        } catch (IOException e) {
            warn.accept("loglet: " + e.getMessage() + (e.getCause() == null ? "" : ": " + e.getCause()));
        }
    }

    /**
     * Stop after the current round. Deliberately not {@code Thread.interrupt()}:
     * file channels are interruptible, and interrupting a thread inside
     * {@code force()} closes the channel under every other user of that log.
     */
    @Override
    public void close() {
        running = false;
        lock.lock();
        try {
            signal.signalAll();
        } finally {
            lock.unlock();
        }
        try {
            thread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        pool.shutdown();
        try {
            pool.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
