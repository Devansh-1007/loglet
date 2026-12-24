# loglet

![loglet: a small Kafka in plain Java. A partition drawn as two sealed segments and an active one, with the recovery point marking where fsynced records end.](docs/social-preview.png)

A durable, log-structured message broker in about 4,000 lines of plain Java. It has
no dependencies: NIO, `FileChannel.transferTo`, `CRC32C` and the page cache do all
the work.

It is a small Kafka. Topics are split into partitions. Each partition is stored as
segmented append-only files with a sparse offset index. Consumers are tracked by
offset, and clients speak a binary protocol over non-blocking sockets. Durability
comes from group-committed fsyncs on a dedicated thread, so the event loop never
waits on the disk. Startup recovery reads only what was written after the last
fsync.

```
                 ┌──────────────────────── broker ─────────────────────────┐
   producer ───▶ │  loglet-io: one thread, one selector, never blocks      │
                 │    request ──▶ PartitionLog ──▶ segment files           │
   consumer ◀─── │       ▲ deferred acks          ▲                        │
                 │       └── loglet-flusher ──────┘ group-committed fsync  │
                 │           loglet-housekeeping:  retention, compaction   │
                 └─────────────────────────────────────────────────────────┘
                     orders-0/  00000000000000000000.log    records
                                00000000000000000000.index  sparse offset index
                                00000000000000838800.log    active segment
                                recovery-point              durable offset + CRC
```

The full design is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). It covers the
on-disk layout, threads and locks, the produce and fetch paths, recovery, failure
modes and a comparison with Kafka.

## Why it is fast

**Sequential writes.** A partition has exactly one writer and no in-place updates.
Appends land at the end of one file, so the disk does sequential I/O even under
many concurrent producers. A B-tree-backed queue does random writes and page splits
for the same workload.

**Batching, not threads.** Each record costs a memory copy and a CRC. Each *batch*
costs one syscall. A million one-record appends and a thousand thousand-record
appends move identical bytes, and only the second is fast.

**Zero-copy fetch.** The on-disk record format *is* the wire format, so a fetch never
deserialises anything. The broker resolves a byte range and calls
`FileChannel.transferTo`. On Linux that is `sendfile(2)`: the bytes go from the page
cache to the socket without touching the JVM heap. The produce path does copy once,
because the broker has to stamp offsets the producer cannot know.

**A sparse index.** There is one 8-byte index entry per 4 KiB of log. A dense index
of a 1 GiB segment of 100-byte records would cost about 80 MiB of RAM; this one
costs about 2 MiB. A lookup is a binary search followed by one 8 KiB read of record
headers.

**Group commit.** One thread does every fsync. Every durable append that arrives
while one fsync is running shares the next one, and different partitions are synced
in parallel. Durable throughput therefore grows with the number of producers instead
of being divided between them.

## Durability

Every record carries its own CRC32C. A crash can hurt a log in two ways, and
recovery handles both:

| Failure | What is on disk | What loglet does |
|---|---|---|
| Process killed mid-append | A length prefix promising bytes that never landed | Truncate the partial record. Everything before it is intact |
| Power loss with a dirty page cache | Stale or zeroed bytes, or a record whose checksum no longer matches | Truncate from that record on, and never serve it |
| Clean shutdown | Everything flushed, recovery point at the end | Read a few KiB per segment and start |

**The recovery point.** After every fsync, each partition writes its durable offset
to a 12-byte checkpoint file. On startup, everything below that offset is trusted:
loglet checks the index's sanity and scans only from the last index entry.
Everything above it is verified record by record. Startup therefore costs what was
written since the last fsync, not the size of the log. A 1.5 GB data directory opens
in **60 ms instead of 885 ms**, and the gap grows with the data. Kafka does the same
with its recovery-point checkpoint.

`--fsync` picks the trade. A producer can always ask for more than the policy gives
by sending `ack=fsynced` on a request.

| Policy | Flushes | Survives | Consumers see |
|---|---|---|---|
| `never` | on roll and shutdown | process crash (the page cache outlives the process) | everything written |
| `batch` (default) | every 10,000 records or 1 s | power loss, minus that window | everything written |
| `always` | before every ack, group-committed | power loss, fully | only what is fsynced |

The last column matters. Under `always`, a consumer that read a record before its
fsync could be shown data that a power cut then erases. After recovery that offset
would be reassigned to a different record. So under `always`, reads stop at the
durable offset, which is the single-node version of Kafka's high watermark.

**A failed fsync is fatal for that partition.** After a failed writeback, Linux may
mark the dirty pages clean and drop them, so retrying fsync can "succeed" for data
that never reached the device. PostgreSQL learned this in 2018. The partition goes
read-only, and every waiting durable ack gets `ERR_STORAGE` instead of a false
success.

Consumer offsets are stored in an ordinary internal log (`__offsets-0`) and replayed
on startup with last-write-wins. Each commit is acknowledged only once it is durable.
The log is compacted: once it reaches three segments, the live map is re-appended as
one batch and the history before it is dropped.

**Retention** removes whole sealed segments by age (`--retention-hours`, default 168)
or total size (`--retention-mb`). It runs on a background thread. The files stay
open for a minute after removal, so a fetch that is already streaming from one
finishes. A quiet partition still rolls after 7 days, so its data can expire.

## Running it

`./demo.sh` walks through all of it in five minutes, one step per Enter: keyed
produce, a consumer group resuming, a live tail, `kill -9` and recovery, and the
group-commit benchmark. It cleans up after itself. By hand:

```bash
mvn package

# terminal 1
java -jar target/loglet.jar server --data ./data --fsync batch

# terminal 2
alias loglet='java -cp target/loglet.jar dev.devansh.loglet.Loglet'
loglet create orders 3
loglet produce orders 0 "first" "second"            # acknowledged once fsynced
loglet produce orders auto "hi" --key user-42      # partition chosen by key hash
loglet consume orders 0
loglet consume orders 0 --group billing --follow   # resume from the group's offset, tail -f
loglet topics
```

Kill the broker with `kill -9`, start it again, and `consume` returns everything
that was acknowledged. The test suite does this four times under load
(`CrashRecoveryTest`).

Server flags: `--port 9092 --data ./data --fsync never|batch|always --segment-mb 128
--flush-every 10000 --flush-ms 1000 --retention-hours 168 --retention-mb -1`.
Every client command also takes `--host` and `--port`.

## Benchmark

```bash
java -jar target/loglet.jar server --data ./bench-data --port 9093
loglet bench --port 9093 --records 2000000 --batch 500 --size 128
loglet bench --port 9093 --records 400000 --batch 50 --ack fsynced --producers 8 --no-consume
loglet bench --port 9093 --e2e --records 5000 --rate 1000     # produce-to-consume latency
```

Latency is measured per request and reported as p50, p99 and p99.9 from a sorted
sample, because averages hide exactly the tail that matters. The first 10% of
requests are discarded as warm-up: the JIT needs a few thousand iterations to
compile the write path, and measuring the interpreter tells you nothing. Client and
broker run on the same machine, so the numbers include no real network. They
measure the storage and protocol path.

### Results

_Ubuntu 26.04, ext4 on NVMe, Intel i5-11300H, JDK 21.0.13, 128-byte payloads,
loopback, `--fsync batch`. "0.1" is the previous version on the same machine and the
same disk, run in the same session. Data was written to the NVMe, not to tmpfs, where
fsync does nothing._

**Concurrent durable producers.** These are the numbers the redesign was for. In 0.1
the event loop called fsync itself, so every producer waited for every other
producer's fsync.

| `ack=fsynced`, batch 50 | 0.1 | 0.2 | |
|---|---:|---:|---|
| 8 producers → 1 partition | 34,050 rec/s, p50 11.5 ms | **139,709 rec/s, p50 2.7 ms** | 4.1× |
| 8 producers → 8 partitions | 33,396 rec/s, p50 11.2 ms | **87,886 rec/s, p50 4.2 ms** | 2.6× |

**Single producer.** One connection with one request in flight is bound by the round
trip or by the device, so throughput is unchanged. The tail is not. In 0.1 the
`batch` policy's periodic fsync ran on the event loop and stalled whichever request
triggered it. Now it runs on the flusher.

| Batch | Ack | Records/sec | MB/sec | p50 | p99 (0.1 → 0.2) | p99.9 |
|------:|-----|------------:|-------:|------:|------:|------:|
| 1   | written | 55,832 | 6.8 | 0.014 ms | 0.042 → 0.043 ms | 0.111 ms |
| 100 | written | 1,281,636 | 156.4 | 0.066 ms | **1.697 → 0.174 ms** | 0.480 ms |
| 500 | written | **1,793,287** | **218.9** | 0.219 ms | **2.719 → 0.869 ms** | 2.095 ms |
| 500 | fsynced | 258,570 | 31.6 | 1.797 ms | 4.473 → 3.497 ms | 16.667 ms |
| 1   | fsynced | 664 | 0.1 | 1.442 ms | 2.404 → 2.559 ms | 5.410 ms |

**Consume.** Fetches of 1 MiB served by `transferTo`, reading 2 M records:
**7,388,385 records/sec, 902 MB/s**, p50 0.655 ms per fetch.

**End to end.** One record every millisecond, from produce until a long-polling
consumer sees it:

| Policy | p50 | p99 | p99.9 |
|---|---:|---:|---:|
| `batch` | 0.173 ms | 0.296 ms | 0.398 ms |
| `always` (reads wait for fsync) | 1.542 ms | 2.429 ms | 5.461 ms |

**Startup** on a 1.5 GB data directory with a warm page cache: **60 ms** after a clean
shutdown, against **885 ms** for 0.1, which verified every byte on every start.

What to read off these tables:

- **Batching is still the biggest lever.** Going from batch 1 to batch 500 moves
  throughput 32× with identical bytes, because the cost is the round trip and the
  syscall, not the data.
- **An fsync costs about 1.4 ms on this device.** That caps a single synchronous
  producer at about 700 durable requests per second, however small the requests are.
  The only way past that cap is to share fsyncs. Group commit does exactly that, and
  it is why durable throughput scales with the number of producers instead of
  dividing between them.
- **Reads outrun writes 4×.** The broker side of a fetch is a byte-range lookup
  and a `transferTo`, and nothing else.

## Protocol

Frames are length-prefixed and big-endian. Each request carries a correlation id;
responses on one connection come back in request order.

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
| Fetch | 3 | topic, partition, offset, maxBytes, [maxWaitMs] → highWatermark, logStartOffset, byteCount, raw records |
| CommitOffset | 4 | group, topic, partition, offset |
| FetchOffset | 5 | group, topic, partition → offset |
| Metadata | 6 | — → topics, partition counts, end offsets |

Error codes: 1 unknown topic, 2 unknown partition, 3 offset out of range (with
`logStartOffset, logEndOffset`), 4 topic exists, 5 malformed request, 6 storage
failure, 7 unsupported API, 8 record too large, 9 internal error.

If a fetch would cut the first record in half, it is widened to include that record
whole, so a consumer with a small buffer still makes progress. With `maxWaitMs`, a
caught-up fetch is held until data arrives or the deadline passes. That is long
polling, and it lets a consumer tail a partition without spinning. Old clients that
omit the field get an immediate answer.

A malformed request costs only the request that sent it. Every length is checked
against the bytes actually present before it sizes an allocation. A frame that
cannot be answered closes only its own connection. A client that pipelines without
reading hits backpressure at 256 queued responses.

## Layout

```
protocol/Protocol.java      wire constants, framing, string codec
storage/Records.java        record format, CRC32C, encode/decode, size limits
storage/Segment.java        one segment file + its sparse index, recovery from a point
storage/PartitionLog.java   rolling, offset lookup, flush, recovery point, retention
storage/LogConfig.java      tunables, with the Kafka equivalent of each
broker/TopicRegistry.java   topics → partitions → directories
broker/OffsetStore.java     consumer offsets, stored as a compacted log
broker/RequestHandler.java  pure request → response (no sockets: unit-testable)
broker/Response.java        heap or zero-copy responses, immediate or deferred
broker/Connection.java      partial reads, ordered outbox, backpressure, resumable writes
broker/Flusher.java         group commit: the only caller of fsync
broker/Broker.java          the event loop, flusher and housekeeping wiring
client/LogletClient.java    blocking client, long poll, key partitioning
bench/Bench.java            throughput, latency and end-to-end harness
```

## Tests

```bash
mvn verify
```

There are 59 tests, with no mocks and no network fixtures. The end-to-end tests
start a real broker on an ephemeral port. They cover:

- **Record codec:** round trip, null keys, truncation, a flipped bit, inner lengths
  that disagree with a valid CRC, and size limits.
- **Storage:** segment rolling, reads across boundaries, torn tails, corrupted
  records, retention by time and size, time-based rolls, the flush policy, and
  flushes racing appends.
- **Recovery:** the trusted prefix below the recovery point, the verified tail above
  it, a garbage checkpoint, a zeroed index, a corrupt sealed segment with a gap
  after it, and leftover deleted files.
- **Broker:** every malformed request shape, a null topic, reserved topic names,
  group commit (far fewer fsyncs than acks), long polls that wake on append and that
  time out, backpressure with thousands of pipelined requests, frames held back by
  a full outbox, half-closed clients, background retention, and offset compaction.
- **Crash:** `CrashRecoveryTest` runs the broker in its own JVM, SIGKILLs it under
  load four times, and checks that every acknowledged record is still there, byte
  for byte. The test is known to fail when recovery's truncation is disabled.

CI runs the suite on JDK 21 and 25. It then starts a real broker, produces, kills
it with `kill -9`, restarts it and reads the message back, and runs a small
benchmark. **Requires JDK 21 or newer.**

## Deliberately not built

These are called out rather than half-implemented:

- **Replication and leader election.** loglet runs on a single node. This is the
  honest boundary: replication is where a log stops being a data structure and
  starts being a distributed system. It is also why durability here has to mean
  fsync, which Kafka mostly avoids.
- **General log compaction.** Only the internal offsets log is compacted. User
  topics have time and size retention.
- **Consumer groups with rebalancing.** Offsets are stored per group, but nothing
  assigns partitions to members.
- **Compression, idempotent producers, transactions.** Delivery is at-least-once.
- **TLS and auth.** loglet assumes a trusted network.

## Licence

MIT
