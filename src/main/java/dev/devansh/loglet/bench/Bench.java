package dev.devansh.loglet.bench;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import dev.devansh.loglet.client.LogletClient;
import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.PartitionLog;

/**
 * The benchmark, which exists so that claims about this broker are numbers
 * instead of adjectives.
 *
 * <p>Method, and its limits, stated plainly:
 *
 * <ul>
 *   <li>Latency is measured per <em>request</em> (a batch), not per record, and
 *       reported as p50/p99/p99.9 from a full sorted sample rather than an
 *       average — averages hide exactly the tail that matters.
 *   <li>The first 10% of requests are discarded as warm-up: the JIT needs a few
 *       thousand iterations before the write path is compiled, and measuring the
 *       interpreter tells you nothing about steady state.
 *   <li>Throughput is records and payload bytes divided by wall-clock time for
 *       the measured window, so batching, syscalls and fsyncs are all inside it.
 *   <li>Client and broker are usually on the same machine, so these numbers
 *       include no real network. They measure the storage and protocol path.
 * </ul>
 */
public final class Bench {

    private Bench() {
    }

    public static final class Config {
        public String host = "127.0.0.1";
        public int port = 9092;
        public String topic = "bench";
        public int partitions = 1;
        public int records = 1_000_000;
        public int valueBytes = 128;
        public int batchSize = 500;
        public int producers = 1;
        public byte ackMode = Protocol.ACK_WRITTEN;
        public boolean consume = true;
        /** Measure produce-to-consume latency at a fixed rate instead of throughput. */
        public boolean endToEnd = false;
        public int rate = 1000;
    }

    public static void run(Config config) throws Exception {
        try (LogletClient admin = new LogletClient(config.host, config.port)) {
            admin.ensureTopic(config.topic, config.partitions);
        }

        if (config.endToEnd) {
            endToEnd(config);
            return;
        }
        System.out.printf("loglet bench - %,d records x %dB, batch %d, %d producer(s), ack=%s%n",
                config.records, config.valueBytes, config.batchSize, config.producers,
                config.ackMode == Protocol.ACK_FSYNCED ? "fsynced" : "written");
        produce(config);
        if (config.consume) {
            consume(config);
        }
    }

    // ---- end to end -----------------------------------------------------

    /**
     * One producer sends one record at a time at a fixed rate; one consumer tails
     * the partition with long-poll fetches. Each record carries its send time, so
     * the consumer measures how long a record takes to become visible — the number
     * a tailing consumer actually experiences, which throughput runs say nothing
     * about. Producer and consumer share a clock because they share a JVM.
     */
    private static void endToEnd(Config config) throws Exception {
        String topic = config.topic + "_e2e";
        try (LogletClient admin = new LogletClient(config.host, config.port)) {
            admin.ensureTopic(topic, 1);
        }
        long start;
        try (LogletClient probe = new LogletClient(config.host, config.port)) {
            start = probe.fetch(topic, 0, 0, 1).highWatermark();
        }
        int total = config.records;
        long[] latencies = new long[total];
        Thread consumer = new Thread(() -> {
            try (LogletClient client = new LogletClient(config.host, config.port, 60_000)) {
                long offset = start;
                int seen = 0;
                while (seen < total) {
                    LogletClient.FetchResult result = client.fetch(topic, 0, offset, 1 << 20, 1_000);
                    long now = System.nanoTime();
                    for (var record : result.records()) {
                        if (seen < total) {
                            latencies[seen++] = now - java.nio.ByteBuffer.wrap(record.value()).getLong();
                        }
                    }
                    offset = result.nextOffset(offset);
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, "e2e-consumer");
        consumer.start();

        long intervalNanos = 1_000_000_000L / Math.max(1, config.rate);
        try (LogletClient producer = new LogletClient(config.host, config.port, 60_000)) {
            byte[] value = new byte[Math.max(8, config.valueBytes)];
            long next = System.nanoTime();
            for (int i = 0; i < total; i++) {
                while (System.nanoTime() < next) {
                    Thread.onSpinWait();
                }
                java.nio.ByteBuffer.wrap(value).putLong(System.nanoTime());
                producer.produce(topic, 0, List.of(new PartitionLog.KeyValue(null, value)), config.ackMode);
                next += intervalNanos;
            }
        }
        consumer.join();

        int warmUp = latencies.length / 10;
        long[] measured = Arrays.copyOfRange(latencies, warmUp, latencies.length);
        Arrays.sort(measured);
        System.out.printf("loglet bench - END TO END: %,d records x %dB at %d/s, ack=%s, long-poll consumer%n",
                total, Math.max(8, config.valueBytes), config.rate,
                config.ackMode == Protocol.ACK_FSYNCED ? "fsynced" : "written");
        System.out.printf("  produce -> visible to consumer%n");
        System.out.printf("    p50   %8.3f ms%n", percentile(measured, 50) / 1e6);
        System.out.printf("    p99   %8.3f ms%n", percentile(measured, 99) / 1e6);
        System.out.printf("    p99.9 %8.3f ms%n", percentile(measured, 99.9) / 1e6);
        System.out.printf("    max   %8.3f ms%n", measured[measured.length - 1] / 1e6);
    }

    // ---- produce --------------------------------------------------------

    private static void produce(Config config) throws Exception {
        int batchesTotal = Math.max(1, config.records / config.batchSize);
        int batchesPerProducer = Math.max(1, batchesTotal / config.producers);

        CountDownLatch ready = new CountDownLatch(config.producers);
        CountDownLatch go = new CountDownLatch(1);
        AtomicLong bytesWritten = new AtomicLong();
        List<long[]> samples = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();

        for (int p = 0; p < config.producers; p++) {
            final int partition = p % config.partitions;
            final long[] latencies = new long[batchesPerProducer];
            samples.add(latencies);
            Thread thread = new Thread(() -> {
                byte[] payload = payload(config.valueBytes);
                try (LogletClient client = new LogletClient(config.host, config.port, 60_000)) {
                    List<PartitionLog.KeyValue> batch = new ArrayList<>(config.batchSize);
                    for (int i = 0; i < config.batchSize; i++) {
                        batch.add(new PartitionLog.KeyValue(null, payload));
                    }
                    ready.countDown();
                    go.await();
                    for (int b = 0; b < batchesPerProducer; b++) {
                        long start = System.nanoTime();
                        client.produce(config.topic, partition, batch, config.ackMode);
                        latencies[b] = System.nanoTime() - start;
                    }
                    bytesWritten.addAndGet((long) batchesPerProducer * config.batchSize * config.valueBytes);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }, "producer-" + p);
            threads.add(thread);
            thread.start();
        }

        ready.await();
        long start = System.nanoTime();
        go.countDown();
        for (Thread thread : threads) {
            thread.join();
        }
        long elapsedNanos = System.nanoTime() - start;

        long totalRecords = (long) batchesPerProducer * config.batchSize * config.producers;
        report("PRODUCE", totalRecords, bytesWritten.get(), elapsedNanos, merge(samples), config.batchSize);
    }

    // ---- consume --------------------------------------------------------

    private static void consume(Config config) throws Exception {
        long start = System.nanoTime();
        long records = 0;
        long bytes = 0;
        List<Long> latencies = new ArrayList<>();

        try (LogletClient client = new LogletClient(config.host, config.port, 60_000)) {
            for (int partition = 0; partition < config.partitions; partition++) {
                long offset = 0;
                while (true) {
                    long requestStart = System.nanoTime();
                    LogletClient.FetchResult result = client.fetch(config.topic, partition, offset, 1 << 20);
                    latencies.add(System.nanoTime() - requestStart);
                    if (result.records().isEmpty()) {
                        break;
                    }
                    records += result.records().size();
                    bytes += (long) result.records().size() * config.valueBytes;
                    offset = result.nextOffset(offset);
                    if (offset >= result.highWatermark()) {
                        break;
                    }
                }
            }
        }

        long elapsedNanos = System.nanoTime() - start;
        long[] sample = new long[latencies.size()];
        for (int i = 0; i < sample.length; i++) {
            sample[i] = latencies.get(i);
        }
        report("CONSUME", records, bytes, elapsedNanos, sample, 0);
    }

    // ---- reporting ------------------------------------------------------

    private static void report(String label, long records, long bytes, long elapsedNanos,
                               long[] latencies, int batchSize) {
        double seconds = elapsedNanos / 1e9;
        double recordsPerSecond = records / seconds;
        double megabytesPerSecond = (bytes / (1024.0 * 1024.0)) / seconds;

        // Drop the warm-up window before computing percentiles.
        int warmUp = latencies.length / 10;
        long[] measured = Arrays.copyOfRange(latencies, Math.min(warmUp, latencies.length), latencies.length);
        Arrays.sort(measured);

        System.out.printf("%n%s%n", label);
        System.out.printf("  records        %,d in %.2fs%n", records, seconds);
        System.out.printf("  throughput     %,.0f records/sec   %.1f MB/sec%n",
                recordsPerSecond, megabytesPerSecond);
        if (measured.length > 0) {
            String unit = batchSize > 0 ? "per batch of " + batchSize : "per fetch";
            System.out.printf("  latency (%s)%n", unit);
            System.out.printf("    p50   %8.3f ms%n", percentile(measured, 50) / 1e6);
            System.out.printf("    p99   %8.3f ms%n", percentile(measured, 99) / 1e6);
            System.out.printf("    p99.9 %8.3f ms%n", percentile(measured, 99.9) / 1e6);
            System.out.printf("    max   %8.3f ms%n", measured[measured.length - 1] / 1e6);
        }
    }

    private static double percentile(long[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        int index = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(index, sorted.length - 1))];
    }

    private static long[] merge(List<long[]> samples) {
        int total = 0;
        for (long[] s : samples) {
            total += s.length;
        }
        long[] all = new long[total];
        int at = 0;
        for (long[] s : samples) {
            System.arraycopy(s, 0, all, at, s.length);
            at += s.length;
        }
        return all;
    }

    /**
     * Random bytes, not zeroes: a compressible payload would flatter any
     * benchmark that ever adds compression, and it keeps the page cache honest.
     */
    private static byte[] payload(int size) {
        byte[] bytes = new byte[size];
        new Random(42).nextBytes(bytes);
        return bytes;
    }

    public static void printUsage() {
        System.out.println("usage: loglet bench [--host H] [--port P] [--topic T] [--partitions N]");
        System.out.println("                    [--records N] [--size BYTES] [--batch N]");
        System.out.println("                    [--producers N] [--ack written|fsynced] [--no-consume]");
        System.out.println("                    [--e2e [--rate PER_SEC]]   produce-to-consume latency");
    }

    /** Parse bench flags; returns null if the arguments are unusable. */
    public static Config parse(String[] args, int from) {
        Config config = new Config();
        try {
            for (int i = from; i < args.length; i++) {
                switch (args[i]) {
                    case "--host": config.host = args[++i]; break;
                    case "--port": config.port = Integer.parseInt(args[++i]); break;
                    case "--topic": config.topic = args[++i]; break;
                    case "--partitions": config.partitions = Integer.parseInt(args[++i]); break;
                    case "--records": config.records = Integer.parseInt(args[++i]); break;
                    case "--size": config.valueBytes = Integer.parseInt(args[++i]); break;
                    case "--batch": config.batchSize = Integer.parseInt(args[++i]); break;
                    case "--producers": config.producers = Integer.parseInt(args[++i]); break;
                    case "--no-consume": config.consume = false; break;
                    case "--e2e": config.endToEnd = true; break;
                    case "--rate": config.rate = Integer.parseInt(args[++i]); break;
                    case "--ack":
                        config.ackMode = "fsynced".equals(args[++i])
                                ? Protocol.ACK_FSYNCED : Protocol.ACK_WRITTEN;
                        break;
                    default:
                        System.out.println("unknown flag: " + args[i]);
                        return null;
                }
            }
        } catch (RuntimeException e) {
            return null;
        }
        return config;
    }

    public static void main(String[] args) throws Exception {
        Config config = parse(args, 0);
        if (config == null) {
            printUsage();
            return;
        }
        run(config);
    }
}
