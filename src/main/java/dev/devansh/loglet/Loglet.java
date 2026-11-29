package dev.devansh.loglet;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import dev.devansh.loglet.bench.Bench;
import dev.devansh.loglet.broker.Broker;
import dev.devansh.loglet.client.LogletClient;
import dev.devansh.loglet.protocol.Protocol;
import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;
import dev.devansh.loglet.storage.Records;

/**
 * Entry point: {@code server}, {@code bench}, and enough of a CLI to poke a
 * running broker without writing code.
 *
 * <pre>
 *   loglet server  [--port 9092] [--data ./data] [--fsync never|batch|always]
 *                  [--segment-mb 128] [--flush-every 10000]
 *   loglet topics  [--port 9092]
 *   loglet create  TOPIC PARTITIONS
 *   loglet produce TOPIC PARTITION MESSAGE...
 *   loglet consume TOPIC PARTITION [FROM_OFFSET]
 *   loglet bench   [flags]
 * </pre>
 */
public final class Loglet {

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            usage();
            return;
        }
        switch (args[0]) {
            case "server":
                server(args);
                break;
            case "bench":
                Bench.Config config = Bench.parse(args, 1);
                if (config == null) {
                    Bench.printUsage();
                    return;
                }
                Bench.run(config);
                break;
            case "topics":
            case "create":
            case "produce":
            case "consume":
                client(args);
                break;
            default:
                usage();
        }
    }

    /**
     * Client commands share {@code --host} and {@code --port}, which may appear
     * anywhere; everything else is positional.
     */
    private static void client(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 9092;
        List<String> positional = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if ("--host".equals(args[i]) && i + 1 < args.length) {
                host = args[++i];
            } else if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else {
                positional.add(args[i]);
            }
        }
        String[] rest = positional.toArray(new String[0]);
        try (LogletClient client = new LogletClient(host, port)) {
            switch (rest[0]) {
                case "topics" -> topics(client);
                case "create" -> create(client, rest);
                case "produce" -> produce(client, rest);
                default -> consume(client, rest);
            }
        }
    }

    private static void server(String[] args) throws Exception {
        int port = 9092;
        File data = new File("data");
        LogConfig config = new LogConfig();

        for (int i = 1; i < args.length; i++) {
            switch (args[i]) {
                case "--port": port = Integer.parseInt(args[++i]); break;
                case "--data": data = new File(args[++i]); break;
                case "--segment-mb": config.segmentBytes(Long.parseLong(args[++i]) * 1024 * 1024); break;
                case "--flush-every": config.flushIntervalRecords(Integer.parseInt(args[++i])); break;
                case "--fsync":
                    config.fsync(LogConfig.Fsync.valueOf(args[++i].toUpperCase()));
                    break;
                default:
                    System.out.println("unknown flag: " + args[i]);
                    usage();
                    return;
            }
        }

        Broker broker = new Broker(data, port, config);
        long start = System.currentTimeMillis();
        broker.start();
        System.out.printf("loglet listening on :%d - data=%s fsync=%s (recovered in %dms)%n",
                broker.port(), data.getAbsolutePath(), config.fsync,
                System.currentTimeMillis() - start);

        // Flush and close cleanly on Ctrl-C so the next start has nothing to truncate.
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

    private static void produce(LogletClient client, String[] args) throws Exception {
        if (args.length < 4) {
            System.out.println("usage: loglet produce TOPIC PARTITION MESSAGE...");
            return;
        }
        String topic = args[1];
        int partition = Integer.parseInt(args[2]);
        List<PartitionLog.KeyValue> batch = new ArrayList<>();
        for (int i = 3; i < args.length; i++) {
            batch.add(new PartitionLog.KeyValue(
                    null, LogletClient.utf8(args[i])));
        }
        long baseOffset = client.produce(topic, partition, batch, Protocol.ACK_FSYNCED);
        System.out.printf("appended %d record(s) at offset %d%n", batch.size(), baseOffset);
    }

    private static void consume(LogletClient client, String[] args) throws Exception {
        if (args.length < 3) {
            System.out.println("usage: loglet consume TOPIC PARTITION [FROM_OFFSET]");
            return;
        }
        String topic = args[1];
        int partition = Integer.parseInt(args[2]);
        long offset = args.length > 3 ? Long.parseLong(args[3]) : 0L;

        while (true) {
            LogletClient.FetchResult result = client.fetch(topic, partition, offset, 1 << 20);
            if (result.records().isEmpty()) {
                System.out.printf("(caught up at offset %d)%n", offset);
                return;
            }
            for (Records.Record record : result.records()) {
                System.out.printf("%d\t%s%n", record.offset(), new String(record.value(), StandardCharsets.UTF_8));
            }
            offset = result.nextOffset(offset);
        }
    }

    private static void usage() {
        System.out.println("loglet - a durable log-structured message broker");
        System.out.println();
        System.out.println("  loglet server  [--port 9092] [--data ./data] [--fsync never|batch|always]");
        System.out.println("                 [--segment-mb 128] [--flush-every 10000]");
        System.out.println("  loglet topics  [--port 9092]");
        System.out.println("  loglet create  TOPIC PARTITIONS");
        System.out.println("  loglet produce TOPIC PARTITION MESSAGE...");
        System.out.println("  loglet consume TOPIC PARTITION [FROM_OFFSET]");
        System.out.println("  loglet bench   [--records N] [--batch N] [--size BYTES] [--ack written|fsynced]");
    }
}
