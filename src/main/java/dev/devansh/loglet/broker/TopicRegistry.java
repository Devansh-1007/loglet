package dev.devansh.loglet.broker;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import dev.devansh.loglet.storage.LogConfig;
import dev.devansh.loglet.storage.PartitionLog;

/**
 * Topics and their partitions, and the mapping from both to directories on disk.
 *
 * <p>The layout is deliberately legible: {@code <data>/<topic>-<partition>/} holds
 * the segment files for that partition. You can find out what a broker is holding
 * with {@code ls}, and a partition can be moved to another machine by copying a
 * directory. Metadata lives in the filesystem rather than in a separate catalogue
 * that could disagree with it.
 *
 * <p>Topic names are restricted so that {@code -} is unambiguously the separator
 * between name and partition index.
 */
public final class TopicRegistry implements AutoCloseable {

    private static final Pattern VALID_TOPIC = Pattern.compile("[a-zA-Z0-9._]{1,200}");

    private final File dataDirectory;
    private final LogConfig logConfig;
    private final ConcurrentHashMap<String, PartitionLog[]> topics = new ConcurrentHashMap<>();

    public TopicRegistry(File dataDirectory, LogConfig logConfig) throws IOException {
        this.dataDirectory = dataDirectory;
        this.logConfig = logConfig;
        if (!dataDirectory.isDirectory() && !dataDirectory.mkdirs()) {
            throw new IOException("cannot create data directory " + dataDirectory);
        }
        loadExisting();
    }

    /**
     * Names starting with {@code __} are reserved for internal logs. Without the
     * reservation a client could create {@code __offsets} and open a second
     * writer on the very files that hold committed offsets.
     */
    public static boolean isValidTopicName(String name) {
        return name != null && !name.startsWith("__") && VALID_TOPIC.matcher(name).matches();
    }

    /** Rebuild the topic map from whatever directories survived the last shutdown. */
    private void loadExisting() throws IOException {
        File[] entries = dataDirectory.listFiles(File::isDirectory);
        if (entries == null) {
            return;
        }
        // topic -> partition index -> directory, so partitions land in the right slots
        // even if the filesystem lists them out of order or one is missing.
        Map<String, TreeMap<Integer, File>> found = new TreeMap<>();
        for (File dir : entries) {
            String name = dir.getName();
            int dash = name.lastIndexOf('-');
            if (dash <= 0 || dash == name.length() - 1) {
                continue;
            }
            String topic = name.substring(0, dash);
            if (topic.startsWith("__")) {
                continue;                                  // internal logs manage themselves
            }
            int partition;
            try {
                partition = Integer.parseInt(name.substring(dash + 1));
            } catch (NumberFormatException e) {
                continue;
            }
            found.computeIfAbsent(topic, k -> new TreeMap<>()).put(partition, dir);
        }

        for (Map.Entry<String, TreeMap<Integer, File>> entry : found.entrySet()) {
            TreeMap<Integer, File> partitions = entry.getValue();
            int count = partitions.lastKey() + 1;
            PartitionLog[] logs = new PartitionLog[count];
            for (int i = 0; i < count; i++) {
                File dir = partitions.get(i);
                if (dir == null) {
                    dir = new File(dataDirectory, entry.getKey() + "-" + i);
                }
                logs[i] = new PartitionLog(dir, logConfig);
            }
            topics.put(entry.getKey(), logs);
        }
    }

    /**
     * Create a topic. Returns false if it already exists — creation is not
     * idempotent on purpose, because silently accepting a different partition
     * count would change how keys hash to partitions and quietly break ordering.
     */
    public synchronized boolean create(String topic, int partitions) throws IOException {
        if (!isValidTopicName(topic)) {
            throw new IllegalArgumentException("invalid topic name: " + topic);
        }
        if (partitions < 1 || partitions > 1024) {
            throw new IllegalArgumentException("partitions must be 1..1024");
        }
        if (topics.containsKey(topic)) {
            return false;
        }
        PartitionLog[] logs = new PartitionLog[partitions];
        try {
            for (int i = 0; i < partitions; i++) {
                logs[i] = new PartitionLog(new File(dataDirectory, topic + "-" + i), logConfig);
            }
        } catch (IOException | RuntimeException e) {
            for (PartitionLog log : logs) {
                if (log != null) {
                    try {
                        log.close();
                    } catch (IOException ignored) {
                        // already failing
                    }
                }
            }
            throw e;
        }
        topics.put(topic, logs);
        return true;
    }

    public boolean exists(String topic) {
        return topic != null && topics.containsKey(topic);
    }

    public int partitionCount(String topic) {
        PartitionLog[] logs = topic == null ? null : topics.get(topic);
        return logs == null ? -1 : logs.length;
    }

    /** @return the log, or null if the topic or partition is unknown. */
    public PartitionLog log(String topic, int partition) {
        PartitionLog[] logs = topic == null ? null : topics.get(topic);
        if (logs == null || partition < 0 || partition >= logs.length) {
            return null;
        }
        return logs[partition];
    }

    /** Every partition log of every topic; safe to call from any thread. */
    public List<PartitionLog> allLogs() {
        List<PartitionLog> all = new ArrayList<>();
        for (PartitionLog[] logs : topics.values()) {
            all.addAll(List.of(logs));
        }
        return all;
    }

    public List<String> topicNames() {
        return new ArrayList<>(new TreeMap<>(topics).keySet());
    }

    @Override
    public void close() throws IOException {
        IOException first = null;
        for (PartitionLog[] logs : topics.values()) {
            for (PartitionLog log : logs) {
                try {
                    log.close();
                } catch (IOException e) {
                    if (first == null) {
                        first = e;
                    }
                }
            }
        }
        topics.clear();
        if (first != null) {
            throw first;
        }
    }
}
