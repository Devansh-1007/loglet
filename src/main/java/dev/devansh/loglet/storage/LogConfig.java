package dev.devansh.loglet.storage;

/** Tunables for a partition log. Defaults are the ones the benchmark reports. */
public final class LogConfig {

    /**
     * When to force writes to the physical device.
     *
     * <p>This is the single knob that trades throughput for durability, and the
     * benchmark measures all three so the cost is a number rather than an opinion.
     */
    public enum Fsync {
        /**
         * Never fsync explicitly; rely on the OS flushing the page cache.
         * Survives a process crash (the page cache outlives the process) but not
         * a power cut. Fastest.
         */
        NEVER,
        /**
         * fsync every {@code flushIntervalRecords} appends. Bounded data loss for
         * a fraction of the cost — the usual production choice.
         */
        BATCH,
        /**
         * fsync before acknowledging every append. Survives power loss; on a
         * consumer SSD this caps throughput at roughly the device's sync rate,
         * typically a few thousand ops/sec.
         */
        ALWAYS
    }

    public long segmentBytes = 128L * 1024 * 1024;
    public int indexIntervalBytes = 4096;
    public Fsync fsync = Fsync.BATCH;
    public int flushIntervalRecords = 10_000;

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

    public LogConfig indexIntervalBytes(int bytes) {
        this.indexIntervalBytes = bytes;
        return this;
    }

    public LogConfig fsync(Fsync policy) {
        this.fsync = policy;
        return this;
    }

    public LogConfig flushIntervalRecords(int records) {
        this.flushIntervalRecords = records;
        return this;
    }
}
