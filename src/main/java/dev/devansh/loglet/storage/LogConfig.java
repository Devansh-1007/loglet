package dev.devansh.loglet.storage;

import java.util.concurrent.TimeUnit;

/**
 * Tunables for a partition log. Where Kafka has the same knob the name says so,
 * and the default is either Kafka's or the reason it differs is given.
 */
public final class LogConfig {

    /**
     * When to force writes to the physical device.
     *
     * <p>This is the single knob that trades throughput for durability, and the
     * benchmark measures all three so the cost is a number rather than an opinion.
     * A producer can always ask for more than the policy gives by sending
     * {@code ack=fsynced} on a request.
     */
    public enum Fsync {
        /**
         * Never fsync explicitly; rely on the OS flushing the page cache.
         * Survives a process crash (the page cache outlives the process) but not
         * a power cut. Fastest.
         */
        NEVER,
        /**
         * fsync every {@code flushIntervalRecords} appends or {@code flushIntervalMs},
         * whichever comes first. Bounded data loss for a fraction of the cost.
         */
        BATCH,
        /**
         * Acknowledge an append only once it is on the device. Survives power
         * loss. Appends that arrive while an fsync is in flight share the next
         * one (group commit), so the cost is one fsync per batch of waiters, not
         * one per request.
         */
        ALWAYS
    }

    /** Roll at this size. Kafka: {@code log.segment.bytes}, default 1 GiB. */
    public long segmentBytes = 128L * 1024 * 1024;
    /** Roll a non-empty segment this old even if it is not full. Kafka: {@code log.roll.ms}. */
    public long segmentMs = TimeUnit.DAYS.toMillis(7);
    /** Kafka: {@code log.index.interval.bytes}, same default. */
    public int indexIntervalBytes = 4096;
    public Fsync fsync = Fsync.BATCH;
    /** Kafka: {@code log.flush.interval.messages}, which defaults to never. */
    public int flushIntervalRecords = 10_000;
    /**
     * Kafka: {@code log.flush.interval.ms}, which also defaults to never because
     * Kafka gets durability from replication. A single node has no replicas, so
     * {@code BATCH} bounds the unflushed window in time as well as in records.
     */
    public long flushIntervalMs = 1000;
    /** Delete sealed segments older than this; -1 keeps them. Kafka: {@code log.retention.ms}, 7 days. */
    public long retentionMs = TimeUnit.DAYS.toMillis(7);
    /** Delete oldest segments while the log exceeds this; -1 is unbounded. Kafka: {@code log.retention.bytes}. */
    public long retentionBytes = -1;
    /** Kafka: {@code log.retention.check.interval.ms}, same default. */
    public long retentionCheckIntervalMs = TimeUnit.MINUTES.toMillis(5);
    /**
     * Grace period between a segment leaving the log and its files being closed,
     * so a fetch still streaming from it finishes. Kafka: {@code file.delete.delay.ms}.
     */
    public long fileDeleteDelayMs = TimeUnit.MINUTES.toMillis(1);

    /**
     * Segments are capped at 2 GiB because index entries store file positions as
     * ints — a deliberate trade (half the index memory) that has to be enforced
     * here rather than discovered as silent corruption at 2 GiB + 1.
     */
    public LogConfig segmentBytes(long bytes) {
        if (bytes < 1024 || bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("segmentBytes must be 1KiB..2GiB, got " + bytes);
        }
        this.segmentBytes = bytes;
        return this;
    }

    public LogConfig segmentMs(long ms) {
        this.segmentMs = positive("segmentMs", ms);
        return this;
    }

    public LogConfig indexIntervalBytes(int bytes) {
        this.indexIntervalBytes = (int) positive("indexIntervalBytes", bytes);
        return this;
    }

    public LogConfig fsync(Fsync policy) {
        this.fsync = policy;
        return this;
    }

    public LogConfig flushIntervalRecords(int records) {
        this.flushIntervalRecords = (int) positive("flushIntervalRecords", records);
        return this;
    }

    public LogConfig flushIntervalMs(long ms) {
        this.flushIntervalMs = positive("flushIntervalMs", ms);
        return this;
    }

    public LogConfig retentionMs(long ms) {
        this.retentionMs = ms < 0 ? -1 : ms;
        return this;
    }

    public LogConfig retentionBytes(long bytes) {
        this.retentionBytes = bytes < 0 ? -1 : bytes;
        return this;
    }

    public LogConfig retentionCheckIntervalMs(long ms) {
        this.retentionCheckIntervalMs = positive("retentionCheckIntervalMs", ms);
        return this;
    }

    public LogConfig fileDeleteDelayMs(long ms) {
        this.fileDeleteDelayMs = Math.max(0, ms);
        return this;
    }

    /** A copy, so internal logs can tune their own without touching the broker's. */
    public LogConfig copy() {
        LogConfig c = new LogConfig();
        c.segmentBytes = segmentBytes;
        c.segmentMs = segmentMs;
        c.indexIntervalBytes = indexIntervalBytes;
        c.fsync = fsync;
        c.flushIntervalRecords = flushIntervalRecords;
        c.flushIntervalMs = flushIntervalMs;
        c.retentionMs = retentionMs;
        c.retentionBytes = retentionBytes;
        c.retentionCheckIntervalMs = retentionCheckIntervalMs;
        c.fileDeleteDelayMs = fileDeleteDelayMs;
        return c;
    }

    private static long positive(String name, long value) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive, got " + value);
        }
        return value;
    }
}
