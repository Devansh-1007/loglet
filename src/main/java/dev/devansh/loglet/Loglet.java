package dev.devansh.loglet;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import dev.devansh.loglet.bench.Bench;
import dev.devansh.loglet.broker.Broker;
import dev.devansh.loglet.client.LogletClient;
import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Records;

/**
 * Entry point: {@code server}, {@code bench}, and enough of a CLI to poke a
 * running broker without writing code. See {@link #usage()} for the commands.
 */
public final class Loglet {

    private static final Set<String> CLIENT_FLAGS = Set.of("--host", "--port", "--group", "--key", "--ack");
    private static final Set<String> CLIENT_SWITCHES = Set.of("--follow");

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            usage();
            return;
        }
        switch (args[0]) {
            case "server" -> server(args);
            case "bench" -> {
                Bench.Config config = Bench.parse(args, 1);
                if (config == null) {
                    Bench.printUsage();
                    return;
                }
                Bench.run(config);
            }
            case "topics", "create", "produce", "consume" -> client(args);
            default -> usage();
        }
    }

    /**
     * Client commands share their flags, which may appear anywhere; everything
     * else is positional.
     */
    private static void client(String[] args) throws Exception {
        Map<String, String> flags = new HashMap<>();
        List<String> positional = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (CLIENT_FLAGS.contains(args[i]) && i + 1 < args.length) {
                flags.put(args[i], args[++i]);
            } else if (CLIENT_SWITCHES.contains(args[i])) {
                flags.put(args[i], "true");
            } else {
                positional.add(args[i]);
            }
        }
        String[] rest = positional.toArray(new String[0]);
        String host = flags.getOrDefault("--host", "127.0.0.1");
        int port = Integer.parseInt(flags.getOrDefault("--port", "9092"));
        try (LogletClient client = new LogletClient(host, port)) {
            switch (rest[0]) {
                case "topics" -> topics(client);
                case "create" -> create(client, rest);
                case "produce" -> produce(client, rest, flags);
                default -> consume(client, rest, flags);
            }
        } catch (LogletClient.LogletException e) {
            System.err.println(e.getMessage());
            System.exit(1);
        }
    }

    private static void server(String[] args) throws Exception {
        int port = 9092;
        File data = new File("data");
        LogConfig config = new LogConfig();

        try {
            for (int i = 1; i < args.length; i++) {
                switch (args[i]) {
                    case "--port" -> port = Integer.parseInt(args[++i]);
                    case "--data" -> data = new File(args[++i]);
                    case "--segment-mb" -> config.segmentBytes(Long.parseLong(args[++i]) * 1024 * 1024);
                    case "--flush-every" -> config.flushIntervalRecords(Integer.parseInt(args[++i]));
                    case "--flush-ms" -> config.flushIntervalMs(Long.parseLong(args[++i]));
                    case "--fsync" -> config.fsync(LogConfig.Fsync.valueOf(args[++i].toUpperCase()));
                    case "--retention-hours" -> {
                        long hours = Long.parseLong(args[++i]);
                        config.retentionMs(hours < 0 ? -1 : hours * 3_600_000L);
                    }
                    case "--retention-mb" -> {
                        long mb = Long.parseLong(args[++i]);
                        config.retentionBytes(mb < 0 ? -1 : mb * 1024 * 1024);
                    }
                    default -> throw new IllegalArgumentException("unknown flag: " + args[i]);
                }
            }
        } catch (RuntimeException e) {
            System.out.println(e.getMessage());
            usage();
            return;
        }

        Broker broker = new Broker(data, port, config);
        long start = System.currentTimeMillis();
        broker.start();
        System.out.printf("loglet listening on :%d - data=%s fsync=%s (recovered in %dms)%n",
                broker.port(), data.getAbsolutePath(), config.fsync,
                System.currentTimeMillis() - start);

        // Flush and close cleanly on Ctrl-C so the recovery point lands at the end
        // of every log and the next start verifies nothing.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nloglet: shutting down");
            try {
                broker.close();
            } catch (Exception e) {
                System.err.println("loglet: unclean shutdown: " + e);
            }
        }));
    }

    private static void topics(LogletClient client) throws Exception {
        Map<String, long[]> metadata = client.metadata();
        if (metadata.isEmpty()) {
            System.out.println("(no topics)");
            return;
        }
        for (Map.Entry<String, long[]> entry : metadata.entrySet()) {
            long total = 0;
            StringBuilder detail = new StringBuilder();
            long[] endOffsets = entry.getValue();
            for (int p = 0; p < endOffsets.length; p++) {
                total += endOffsets[p];
                detail.append(p == 0 ? "" : ", ").append("p").append(p).append("=").append(endOffsets[p]);
            }
            System.out.printf("%-24s %d partition(s)  %,d records  [%s]%n",
                    entry.getKey(), endOffsets.length, total, detail);
        }
    }

    private static void create(LogletClient client, String[] args) throws Exception {
        if (args.length < 3) {
            System.out.println("usage: loglet create TOPIC PARTITIONS");
            return;
        }
        int partitions = client.createTopic(args[1], Integer.parseInt(args[2]));
        System.out.printf("created %s with %d partition(s)%n", args[1], partitions);
    }

    /**
     * {@code produce TOPIC PARTITION MSG...}, or with {@code --key K} the partition
     * may be {@code auto} and is chosen by hashing the key.
     */
    private static void produce(LogletClient client, String[] args, Map<String, String> flags)
            throws Exception {
        if (args.length < 4) {
            System.out.println("usage: loglet produce TOPIC PARTITION|auto MESSAGE... [--key K] [--ack written|fsynced]");
            return;
        }
        String topic = args[1];
        byte[] key = flags.containsKey("--key") ? LogletClient.utf8(flags.get("--key")) : null;
        int partition;
        if ("auto".equals(args[2])) {
            if (key == null) {
                System.out.println("partition 'auto' needs --key");
                return;
            }
            long[] partitions = client.metadata().get(topic);
            if (partitions == null) {
                System.out.println("unknown topic " + topic);
                return;
            }
            partition = LogletClient.partitionFor(key, partitions.length);
        } else {
            partition = Integer.parseInt(args[2]);
        }
        byte ack = "written".equals(flags.get("--ack")) ? Protocol.ACK_WRITTEN : Protocol.ACK_FSYNCED;

        List<PartitionLog.KeyValue> batch = new ArrayList<>();
        for (int i = 3; i < args.length; i++) {
            batch.add(new PartitionLog.KeyValue(key, LogletClient.utf8(args[i])));
        }
        long baseOffset = client.produce(topic, partition, batch, ack);
        System.out.printf("appended %d record(s) to %s-%d at offset %d%n", batch.size(), topic, partition, baseOffset);
    }

    /**
     * {@code consume TOPIC PARTITION [FROM]}. With {@code --group G} it resumes
     * from the group's committed offset and commits as it goes; with
     * {@code --follow} it long-polls for new records instead of exiting when
     * caught up, like {@code tail -f}.
     */
    private static void consume(LogletClient client, String[] args, Map<String, String> flags)
            throws Exception {
        if (args.length < 3) {
            System.out.println("usage: loglet consume TOPIC PARTITION [FROM_OFFSET] [--group G] [--follow]");
            return;
        }
        String topic = args[1];
        int partition = Integer.parseInt(args[2]);
        String group = flags.get("--group");
        boolean follow = flags.containsKey("--follow");

        long offset = 0L;
        if (args.length > 3) {
            offset = Long.parseLong(args[3]);
        } else if (group != null) {
            offset = Math.max(0, client.committed(group, topic, partition));
        }

        while (true) {
            LogletClient.FetchResult result;
            try {
                result = client.fetch(topic, partition, offset, 1 << 20, follow ? 10_000 : 0);
            } catch (LogletClient.LogletException e) {
                if (e.errorCode != Protocol.ERR_OFFSET_OUT_OF_RANGE) {
                    throw e;
                }
                long start = client.fetch(topic, partition, Long.MAX_VALUE / 2, 1).logStartOffset();
                System.out.printf("(offset %d has expired; resuming from %d)%n", offset, start);
                offset = start;
                continue;
            }
            for (Records.Record record : result.records()) {
                String key = record.key() == null ? "" : new String(record.key(), StandardCharsets.UTF_8) + "\t";
                System.out.printf("%d\t%s%s%n", record.offset(), key,
                        new String(record.value(), StandardCharsets.UTF_8));
            }
            long next = result.nextOffset(offset);
            if (group != null && next != offset) {
                client.commit(group, topic, partition, next);
            }
            offset = next;
            if (result.records().isEmpty() && !follow) {
                System.out.printf("(caught up at offset %d)%n", offset);
                return;
            }
        }
    }

    private static void usage() {
        System.out.println("loglet - a durable log-structured message broker");
        System.out.println();
        System.out.println("  loglet server  [--port 9092] [--data ./data] [--fsync never|batch|always]");
        System.out.println("                 [--segment-mb 128] [--flush-every 10000] [--flush-ms 1000]");
        System.out.println("                 [--retention-hours 168] [--retention-mb -1]");
        System.out.println("  loglet topics  [--host H] [--port P]");
        System.out.println("  loglet create  TOPIC PARTITIONS");
        System.out.println("  loglet produce TOPIC PARTITION|auto MESSAGE... [--key K] [--ack written|fsynced]");
        System.out.println("  loglet consume TOPIC PARTITION [FROM_OFFSET] [--group G] [--follow]");
        System.out.println("  loglet bench   [--records N] [--batch N] [--size BYTES] [--ack written|fsynced]");
        System.out.println("                 [--producers N] [--partitions N] [--no-consume]");
    }
}
