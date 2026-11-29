# loglet

A durable, log-structured message broker in ~2,000 lines of plain Java. No dependencies —
NIO, `FileChannel.transferTo`, `CRC32C` and the page cache are the whole toolkit.

It is a small Kafka: topics split into partitions, partitions stored as segmented
append-only files, consumers tracked by offset, and a binary protocol over one
non-blocking socket per client.

```
                 ┌──────────────────────────────────────────────┐
   producer ───▶ │  broker (one thread, one selector)           │
                 │                                              │
   consumer ◀─── │  request ──▶ PartitionLog ──▶ Segment files  │
                 └──────────────────────────────────────────────┘
                                    │
                    topic-0/  00000000000000000000.log   ← records
                              00000000000000000000.index ← sparse offset index
                              00000000000000123456.log
```

## Why it is fast (and where it is not)

**Sequential writes.** A partition has exactly one writer and no in-place updates.
Appends land at the end of one file, so the disk does sequential I/O even under
many concurrent producers. A B-tree-backed queue does random writes and page
splits for the same workload.

**Batching, not threads.** The per-record cost is a memory copy and a CRC; the
per-*batch* cost is one syscall and (depending on policy) one fsync. A million
one-record appends and a thousand thousand-record appends move identical bytes,
and only the second is fast. The benchmark varies batch size and thread count so
you can see that batch size moves the number by orders of magnitude and thread
count barely moves it at all.

**Zero-copy fetch.** The on-disk record format *is* the wire format, so a fetch
never deserialises anything: the broker resolves a byte range and calls
`FileChannel.transferTo`, and on Linux that is `sendfile(2)` — page cache to
socket, never touching the JVM heap. Any format conversion on the read path would
destroy this, so there is none. The produce path does copy once, because the
broker must stamp offsets the producer cannot know.

**A sparse index.** One index entry per 4 KiB of log, 8 bytes each. A dense index
of a 1 GiB segment of 100-byte records would cost ~80 MiB of RAM; this costs ~2 MiB
and turns a lookup into "binary search the index, then scan forward at most 4 KiB"
— sequential, and almost always already in the page cache.

**Where it is not fast, stated honestly.** The event loop is a single thread. With
`--fsync always` it blocks on the device for the duration of each fsync and every
other connection waits; the benchmark reports that cost rather than hiding it.
Fixing it properly means handing appends to a small io pool and completing
responses asynchronously — the protocol already carries a correlation id per
request precisely so responses may return out of order, so the change is contained
to `Broker.java`.

## Durability

Every record carries its own CRC32C. On startup each segment is walked and
truncated at the first record that does not verify, because there are exactly two
ways a crash hurts a log:

| Failure | What is on disk | What loglet does |
|---|---|---|
| Process killed mid-append | Length prefix promises bytes that never landed | Truncate the partial record; everything before it is intact |
| Power loss with a dirty page cache | A record whose checksum no longer matches | Truncate from that record on; never serve it |
| Clean shutdown | Everything flushed | Nothing to do |

That is the difference between "the process died" and "we lost data", and it is
why the checksum is per record rather than per file.

`--fsync` picks the trade:

| Policy | Survives | Cost |
|---|---|---|
| `never` | Process crash (page cache outlives the process) | None |
| `batch` (default) | Power loss, minus the last N records | One fsync per N appends |
| `always` | Power loss, fully | One fsync per append — device-bound |

Consumer offsets are stored in an ordinary internal log (`__offsets-0`) as
key/value records, replayed on startup with last-write-wins. Durability, ordering
and recovery were solved once, so committing an offset inherits all of it for
about thirty lines. The in-memory map is a cache of a fold over that log, not the
source of truth.

## Running it

```bash
mvn package

# terminal 1
java -jar target/loglet-0.1.0.jar server --data ./data --fsync batch

# terminal 2
java -cp target/loglet-0.1.0.jar dev.devansh.loglet.Loglet create orders 3
java -cp target/loglet-0.1.0.jar dev.devansh.loglet.Loglet produce orders 0 "first" "second"
java -cp target/loglet-0.1.0.jar dev.devansh.loglet.Loglet consume orders 0
java -cp target/loglet-0.1.0.jar dev.devansh.loglet.Loglet topics
```

Kill the broker with `kill -9`, start it again, and `consume` returns everything
that was acknowledged with `--ack fsynced`.

## Benchmark

```bash
java -jar target/loglet-0.1.0.jar server --data ./bench-data --fsync batch --port 9093
java -cp target/loglet-0.1.0.jar dev.devansh.loglet.Loglet bench \
    --port 9093 --records 1000000 --size 128 --batch 500
```

Latency is measured per request and reported as p50/p99/p99.9 from a sorted
sample — averages hide exactly the tail that matters. The first 10% of requests
are discarded, because the JIT needs a few thousand iterations before the write
path is compiled and measuring the interpreter tells you nothing. Client and
broker run on the same machine, so these numbers include no real network: they
measure the storage and protocol path.

### Results

_Windows, JDK 17.0.18, 128-byte payloads, one producer, client and broker on the
same machine over loopback._

**Produce** — latency is per request, so a batch of 500 and a batch of 1 are not
the same unit; that is the point.

| Batch | Ack | Records/sec | MB/sec | p50 | p99 | p99.9 |
|------:|-----|------------:|-------:|------:|------:|------:|
| 1   | written | 8,455 | 1.0 | 0.087 ms | 0.366 ms | 0.756 ms |
| 100 | written | 339,987 | 41.5 | 0.197 ms | 2.807 ms | 6.955 ms |
| 500 | written | **719,726** | **87.9** | 0.454 ms | 4.483 ms | 7.511 ms |
| 500 | fsynced | 226,073 | 27.6 | 2.097 ms | 3.454 ms | 3.797 ms |

**Consume** — 1 MiB fetches served by `transferTo`, so the records never enter
the JVM heap on the broker side.

| Source | Records/sec | MB/sec | p50 | p99 |
|---|------------:|-------:|------:|------:|
| 100k records | 422,948 | 51.6 | 10.775 ms | 31.621 ms |
| 1M records | **1,013,892** | **123.8** | 6.066 ms | 16.593 ms |

Three things worth reading off this table:

**Batching is worth 85×.** Batch 1 to batch 500 takes produce from 8.5k to 720k
records/sec on identical hardware moving identical bytes. Per-request latency
barely moves (0.087 ms → 0.454 ms for 500× the payload), because the cost is the
round trip and the syscall, not the data. This is the single most important thing
to understand about a log-structured broker, and it is why the client API takes a
list rather than a record.

**An fsync per request costs 3.2×**, and buys power-loss durability. Note that
tail latency actually *improves* (p99.9 7.5 ms → 3.8 ms): forcing every request
keeps the page cache shallow, so no single request inherits a large writeback.
Slower, but more predictable — a real trade rather than a free lunch.

**Reads outrun writes by ~1.4×** (1.01M vs 720k records/sec) despite the fetch
path also doing checksum-free decoding on the client. The broker side of a fetch
is a byte-range lookup and a `transferTo`; there is nothing else to pay for.

## Protocol

Length-prefixed frames, big-endian, correlation id per request so a client may
pipeline.

```
frame    := int32 length | payload
request  := int16 apiKey | int32 correlationId | body
response := int32 correlationId | int16 errorCode | body

record   := int32 length | int32 crc32c | int64 offset | int64 timestampMs
          | int32 keyLength | key | int32 valueLength | value
```

| API | Key | Body |
|---|---|---|
| CreateTopic | 1 | topic, partitions → partitions |
| Produce | 2 | topic, partition, ackMode, count, records → baseOffset, logEndOffset |
| Fetch | 3 | topic, partition, offset, maxBytes → highWatermark, byteCount, raw records |
| CommitOffset | 4 | group, topic, partition, offset |
| FetchOffset | 5 | group, topic, partition → offset |
| Metadata | 6 | — → topics, partition counts, end offsets |

A fetch that would slice the first record in half is widened to include it whole,
so a consumer with a small buffer makes progress instead of spinning.

## Layout

```
protocol/Protocol.java      wire constants, framing, string codec
storage/Records.java        record format, CRC32C, encode/decode
storage/Segment.java        one segment file + its sparse index, recovery
storage/PartitionLog.java   segment rolling, offset lookup, fsync policy
broker/TopicRegistry.java   topics → partitions → directories
broker/OffsetStore.java     consumer offsets, stored as a log
broker/RequestHandler.java  pure request → response (no sockets: unit-testable)
broker/Connection.java      partial reads, outbox, resumable zero-copy writes
broker/Broker.java          the event loop
client/LogletClient.java    blocking client
bench/Bench.java            throughput and latency harness
```

`RequestHandler` deliberately knows nothing about sockets, which is why every API
is testable by handing it a `ByteBuffer`.

## Tests

```bash
mvn test
```

21 tests, no mocks and no network fixtures — the end-to-end ones start a real
broker on an ephemeral port. They cover the record codec (round trip, null keys,
truncated reads, a single flipped bit), segment rolling, reads across segment
boundaries, torn-tail truncation, a corrupted record being discarded rather than
served, restart durability for both data and committed offsets, error codes on a
live connection, and a ~2 MiB fetch that only passes if partial socket writes and
`transferTo` resumption are handled.

CI runs the suite on JDK 21 and 25, then starts a real broker, round-trips a
message, restarts it and reads the message back.

**Requires JDK 21 or newer** (`<release>21</release>` in `pom.xml`).

## Deliberately not built

Called out rather than half-implemented:

- **Replication and leader election.** Single node. This is the honest boundary —
  replication is where a log stops being a data structure and starts being a
  distributed system.
- **Log compaction and retention.** The offsets log grows without bound if a
  consumer commits forever.
- **Consumer groups with rebalancing.** Offsets are stored per group, but nothing
  assigns partitions to members.
- **TLS and auth.** Trusted-network assumption.

## Licence

MIT
