# loglet architecture

How the broker works, end to end: what is on disk, what happens to a request,
which thread does what, and what happens when things fail. The README says *what*
loglet does and how fast; this document says *how*, with the reasoning behind each
choice and where Kafka made the same choice or a different one.

- [1. The shape of the system](#1-the-shape-of-the-system)
- [2. On disk](#2-on-disk)
- [3. Threads, and who may touch what](#3-threads-and-who-may-touch-what)
- [4. A produce, end to end](#4-a-produce-end-to-end)
- [5. A fetch, end to end](#5-a-fetch-end-to-end)
- [6. Durability and group commit](#6-durability-and-group-commit)
- [7. Recovery](#7-recovery)
- [8. Retention and compaction](#8-retention-and-compaction)
- [9. Connections, backpressure and ordering](#9-connections-backpressure-and-ordering)
- [10. Failure modes](#10-failure-modes)
- [11. Compared with Kafka](#11-compared-with-kafka)
- [12. Concepts worth knowing first](#12-concepts-worth-knowing-first)
- [References](#references)

---

## 1. The shape of the system

```
                         ┌──────────────────────────── broker JVM ─────────────────────────────┐
                         │                                                                     │
 producer ──┐            │  loglet-io (one thread, one Selector)                               │
 producer ──┼── TCP ────▶│   Connection ─▶ RequestHandler ─▶ TopicRegistry ─▶ PartitionLog ──┐ │
 consumer ◀─┘            │      ▲  outbox (ordered, may hold deferred responses)             │ │
                         │      │                                                            ▼ │
                         │      │  wakeup()          loglet-flusher ──▶ loglet-fsync ×8 ─▶ Segment files
                         │      └──────────────────── "durable up to N"                       ▲ │
                         │                                                                    │ │
                         │                           loglet-housekeeping: retention,          │ │
                         │                           offsets compaction, delayed deletes ─────┘ │
                         └─────────────────────────────────────────────────────────────────────┘
```

| Layer | Classes | Knows about |
|---|---|---|
| Storage | `Records`, `Segment`, `PartitionLog`, `LogConfig` | files, offsets, checksums. No sockets, no threads of its own. |
| Broker | `TopicRegistry`, `OffsetStore`, `RequestHandler`, `Response`, `Connection`, `Flusher`, `Broker` | requests, connections, scheduling. |
| Protocol | `Protocol` | frame layout, API keys, error codes. Shared by both sides. |
| Client | `LogletClient` | a blocking socket and the protocol. |

The storage layer is usable on its own (the tests drive `PartitionLog` directly),
and `RequestHandler` is pure: bytes in, `Response` out, no sockets. Those two seams
are why most of the behaviour is testable without opening a port.

## 2. On disk

```
data/
├── orders-0/
│   ├── 00000000000000000000.log      records, offsets 0 .. 838,799
│   ├── 00000000000000000000.index    sparse index for that file
│   ├── 00000000000000838800.log      the active segment: appends go here
│   ├── 00000000000000838800.index
│   └── recovery-point                12 bytes: durable offset + CRC32C
├── orders-1/ …
└── __offsets-0/                      committed consumer offsets, as a log
```

The layout is the metadata. A topic is the set of directories named `<topic>-<n>`;
there is no catalogue that could disagree with the files. Topic names are limited
to `[a-zA-Z0-9._]` so `-` is unambiguous, and names beginning with `__` are reserved
for internal logs.

### Records

```
record := int32 length        bytes that follow (crc + body)
          int32 crc32c        over every byte after this field
          int64 offset        assigned by the broker
          int64 timestampMs   broker time at append (Kafka: LogAppendTime)
          int32 keyLength     -1 for null
          byte[] key
          int32 valueLength
          byte[] value
```

32 bytes of overhead per record. The format on disk is exactly the format on the
wire, which is what makes the fetch path zero-copy (§5). The checksum is per
record, so recovery can keep everything up to the first bad record instead of
discarding a whole file (§7). Records are capped at 64 MiB, and the cap is enforced
on write as well as read: a record the reader would reject must never be
acknowledged, or the next restart would truncate it and everything after it.

### Segments

A partition is a sequence of segments; each is named after its first offset,
zero-padded to 20 digits so lexical order is numeric order. Finding the segment
for an offset is a floor lookup in a `TreeMap`. Only the last segment (the *active*
one) is ever written. A segment *rolls* when the next batch would push it past
`segmentBytes` (128 MiB) or when it is older than `segmentMs` (7 days) — the second
rule exists so a quiet partition eventually seals and can expire.

### The sparse index

One 8-byte entry (`int32 relativeOffset, int32 position`) per 4 KiB of log.
Relative offsets fit in an int, which halves the index; positions are ints, which
caps a segment at 2 GiB, a limit `LogConfig` enforces rather than discovers.

Lookup: binary search the in-memory copy for the last entry at or below the target,
then walk record headers forward — at most one interval, read with a single 8 KiB
`pread`. Entries are added inside a batch as well as at batch boundaries, so a
lookup into the middle of a large batch costs the same as anywhere else.

The index is *derived* data. It is never trusted blindly: on open it is checked for
strictly ascending offsets and positions within the file, and rebuilt from the log
if it fails. A power cut can leave an unsynced file full of zeros; zeros fail the
check.

### The recovery point

`recovery-point` holds the partition's durable offset and its CRC32C, rewritten in
place after every successful flush. It is written strictly *after* the fsync it
describes, so a stale or torn checkpoint can only understate what is durable —
recovery then verifies a little more — and can never overstate it. A checkpoint
whose CRC does not match is treated as zero: verify everything.

## 3. Threads, and who may touch what

| Thread | Does | Never does |
|---|---|---|
| `loglet-io` | accept, read, parse, append, resolve fetches, write responses, release deferred responses | fsync, sleep, wait on another thread |
| `loglet-flusher` | collect flush requests, run each round's fsyncs, wake `loglet-io` | touch a socket |
| `loglet-fsync` ×8 | `PartitionLog.flush()` for one log each, in parallel | anything else |
| `loglet-housekeeping` | retention, offsets compaction, delayed segment deletion | touch a socket |

Every socket and every `Connection` belongs to `loglet-io`, so none of that state is
locked. Shared state is the logs, and each `PartitionLog` has two locks:

- its **monitor**, held briefly by `append`, `read`, `flushDue`, `applyRetention` and
  by `flush` only to capture and publish state;
- a **flush lock**, held for the whole of a flush so two flushes of one log never
  interleave (one could otherwise publish a durable offset before a sealed segment
  that the other took has been forced).

Lock order is always flush lock → monitor; nothing that holds the monitor waits for
the flush lock. The durable offset is `volatile`, so `loglet-io` reads it without
locking when it checks whether an ack may go.

No thread is ever interrupted. File channels are interruptible: interrupting a
thread inside `force()` closes the channel for every user of that log. Shutdown
signals instead (a condition variable for the flusher; `shutdown()` with delayed
tasks cancelled for housekeeping).

## 4. A produce, end to end

1. **Frame.** `Connection` accumulates bytes until a whole length-prefixed frame is
   buffered, and hands `RequestHandler` a slice of exactly that frame, so a
   malformed body cannot read into the next request.
2. **Parse.** Every length from the network is checked against the bytes actually
   present before it sizes an allocation. Anything malformed gets an error code;
   any unexpected `RuntimeException` becomes `ERR_INTERNAL` for that request alone.
3. **Validate the batch.** Every record is checked against the format limit before
   anything is written; a batch is appended whole or not at all.
4. **Append.** Under the log's monitor: roll if needed, assign offsets, encode the
   whole batch into one buffer, one positional `write`. The bytes are in the page
   cache; nothing is forced. The broker copies the payload once here, because it
   has to stamp offsets the producer could not know.
5. **Decide the ack.**
   - `ack=written`, policy not `always`: the response is ready now. If the policy
     says a flush is due (every 10,000 records, or 1 s since the oldest unflushed
     append), ask the flusher for one — and reply without waiting for it.
   - `ack=fsynced`, or policy `always`: ask the flusher, and put a *deferred*
     response in the outbox: "send this once `durableOffset ≥ endOffset`".
6. **Write.** The outbox is drained immediately, in the same loop iteration — no
   extra trip through the selector — until it reaches a deferred response or the
   socket is full.

## 5. A fetch, end to end

1. **Resolve.** `PartitionLog.read(offset, maxBytes)`. An offset below the log start
   or *above* the log end is `ERR_OFFSET_OUT_OF_RANGE`, and the error carries both
   bounds so the client can reset. Treating "above the end" as caught up would be
   wrong after a crash loses unflushed data: the consumer's offset would then point
   past the new end, and new records would reuse offsets below it unseen. Then:
   floor lookup for the segment,
   index lookup for the position, then a byte range `[position, position + n)`
   within that one segment. If `maxBytes` would cut the first record, the range is
   widened to include it, so a consumer with a tiny buffer still advances. If the
   offset falls in a gap left by recovery (§7), the range starts at the next
   segment instead.
2. **Respond.** The header (30 bytes: frame length, correlation id, error code, high
   watermark, log start offset, byte count) is built in the heap. The records are not:
   `Connection` calls `FileChannel.transferTo` on the segment, which on Linux is
   `sendfile(2)` — page cache to socket inside the kernel, never through the JVM. A
   non-blocking socket accepts what it likes, so the response remembers how much has
   gone and resumes on the next writable event.
3. **Long poll.** A caught-up consumer may send `maxWaitMs`. Instead of an empty
   reply, the response is deferred: it is re-checked whenever the event loop
   iterates — which it does right after every append — and released as soon as data
   exists or the deadline passes. The selector's timeout is set to the nearest
   deadline, so nothing polls. `consume --follow` uses this to tail a partition with
   one round trip of latency and no spinning.

The response may end with a partial record when `maxBytes` cuts the last one. That
is normal; the client decodes whole records and asks again from the next offset.

## 6. Durability and group commit

The fsync policy decides when data is forced; the producer can always ask for more
than the policy gives with `ack=fsynced`.

| Policy | Flushes when | A crash loses |
|---|---|---|
| `never` | only on segment roll and shutdown | nothing on process crash; unflushed data on power loss |
| `batch` (default) | 10,000 records or 1 s since the oldest unflushed append | at most that window on power loss |
| `always` | before every ack | nothing that was acknowledged |

**What consumers may see.** Under `never` and `batch`, a fetch serves everything
written. Under `always` it stops at the durable offset. Otherwise a consumer could
read a record before its fsync, a power cut could erase it, and recovery would
reassign its offset to a different record. The consumer would then have processed
something that, as far as the log is concerned, never existed. This is the
single-node version of Kafka's high watermark, which is the replicated offset rather
than the written one. It costs one group-commit round of visibility latency (about
1.5 ms p50 on the README's machine), because the flusher's wakeup releases parked
fetches as soon as their data is durable.

**New files need their directory synced.** Forcing a file's data does not, by POSIX,
make its directory entry durable. A freshly rolled segment could otherwise vanish in
a power cut, taking offsets the checkpoint had already called durable with it. The
flush after a roll therefore also fsyncs the partition directory. Creating a
partition fsyncs the data directory. Kafka does the same.

**Why the flusher exists.** In 0.1 the event loop called `force()` itself, so one
producer asking for durability stalled every other connection for the length of an
fsync. Now the event loop only *requests* a flush. `Flusher` waits for requests,
takes everything that arrived since its last round, flushes each distinct log once —
different logs in parallel on the `loglet-fsync` pool — and then calls
`selector.wakeup()`. The event loop re-checks its deferred responses and releases
every one whose offset is now covered.

**Why that is group commit.** While a round's fsync is in progress, durable produces
from every connection keep arriving and keep being appended. None of them waits for
an fsync of its own: they all ride the next round. The slower the device, the more
each round covers, which is exactly when sharing matters. PostgreSQL's WAL and
MySQL's binlog do the same; PostgreSQL can also delay deliberately
(`commit_delay`) to grow groups, which loglet does not — a group is whatever
accumulated during the previous fsync.

**Why rounds are parallel across logs.** One fsync covers one file. With eight
partitions, a sequential round costs eight device round trips. Issued concurrently,
an NVMe device services them from its queues and ext4's journal can fold them into one
commit, so the round costs little more than one.

**How flush stays off the append path.** `PartitionLog.flush()` takes the monitor
only to read `nextOffset`, take the list of sealed-but-unforced segments, and note
the active segment. It releases the monitor, forces those files, then publishes
`durableOffset = target` and rewrites the recovery point. Appends that land during
the force are not covered by it and do not need to be: they are covered by the next.

**When fsync fails.** The log becomes read-only: appends and later flushes fail,
and every waiting durable ack resolves to `ERR_STORAGE`. Retrying is not safe. After
a failed writeback Linux may mark the dirty pages clean and drop them, so a second
fsync can report success for data that never reached the device. PostgreSQL found
this in 2018 ("fsyncgate"), and the USENIX ATC '20 study found ext4, XFS and Btrfs
all behave that way. The only honest response is to stop accepting writes to that
log and let an operator restart the broker. Recovery then trusts nothing past the
last good checkpoint.

## 7. Recovery

A crash can leave two kinds of damage at the end of the active segment:

| Failure | What is on disk | Detected by |
|---|---|---|
| process killed mid-write | a length prefix promising bytes that never landed | record shorter than its length |
| power loss with dirty pages | bytes that are stale, zeroed or half-new | CRC mismatch, implausible length, offset out of sequence |

**What gets read on startup.** Per partition, read the recovery point `R`. For each
segment:

- If the segment starts at or after `R`, nothing in it was ever promised durable:
  rebuild its index from scratch and verify every record.
- Otherwise load the index, sanity-check it, and find the last entry at or below
  `R`. Keep the index up to that entry and verify records only from there to the
  end of the file. For a sealed segment wholly below `R`, that is one index
  interval, about 4 KiB.

Verifying a record means: whole (not truncated), CRC matches, inner key/value
lengths agree with the outer length, offset exactly one past the previous. The
segment is truncated at the first record that fails, and the truncation is forced
before the log opens for writes.

After a clean shutdown `R` is the end of every log, so startup reads a few KiB per
segment however much data there is. After a crash the work is proportional to what
was written since the last fsync. On the machine in the README, a 1.5 GB data
directory opens in about 60 ms after a clean shutdown, against about 890 ms when
everything is verified — the cost every start paid in 0.1.

**If damage is found below the recovery point** — bit rot, or a file edited by hand
— that segment is truncated and later segments are kept. The log has a gap, and a
fetch inside it is served from the next segment that exists; records carry their
own offsets, so the consumer sees the jump. Empty segments in the gap (what a power cut
can leave of a file) are skipped too, and do not hold up retention. Kafka deletes
everything after the
corruption, which is right for a replica that can refetch from a leader. A single
node has no leader to ask.

**What this does not catch.** A record below `R` that was damaged in the middle of a
trusted segment is not re-verified on startup. It is caught by the consumer: the
client checks every record's CRC on decode.

## 8. Retention and compaction

**Retention** runs on the housekeeping thread every 5 minutes. For each log it removes
the oldest sealed segments while either rule holds:

- `retentionMs` (7 days): the segment's newest record is older than this;
- `retentionBytes` (unbounded): removing the segment still leaves at least this much.

Only a prefix is removed, only segments that are durable and not waiting for a
flush, and never the active segment. A removed segment leaves the log at once (its
offsets become `ERR_OFFSET_OUT_OF_RANGE`, and fetches report the new log start
offset). Its files are renamed to `*.deleted` but stay open for
`fileDeleteDelayMs` (1 minute), so a fetch that was already streaming from it
finishes, and are then closed and deleted. A restart during the delay deletes
`*.deleted` files on open.

**The offsets log is compacted, not expired.** Only the latest commit per
`group|topic|partition` matters. When the log reaches three segments, housekeeping
appends the whole live map as one batch, waits for that batch to be durable, and
drops every segment before it. Every key's latest value is now in the snapshot or
after it, so replay gives the same map. Kafka gets this effect with a background
cleaner that merges segments; for a live set this small, rewriting it is simpler and
obviously correct.

## 9. Connections, backpressure and ordering

**Ordering.** Responses on one connection leave in request order, even when an early
one is deferred: a deferred response blocks the ones behind it on that connection
only. This is Kafka's guarantee too, and it means a pipelining client can match
responses by position. Across connections there is no ordering.

**Backpressure.** A client that pipelines requests without reading responses would
otherwise grow the outbox without bound. At 256 queued responses the connection
stops reading; already-buffered frames wait, and TCP flow control pushes back on the
sender. As the outbox drains, buffered frames are dispatched again without waiting
for new bytes to arrive.

**Interest ops.** `OP_WRITE` is registered only while bytes are stuck behind a full
socket, because a writable socket is almost always writable and leaving it registered
turns the loop into a busy spin. `OP_READ` is registered only while the outbox has
room.

**Held-back frames.** When the outbox drains, the connection keeps dispatching for as
long as a whole frame is still buffered. Nothing else would wake it: the client sent
those bytes long ago and is now waiting for answers. A client that half-closes after
sending gets every answer before the broker closes its side.

**Isolation.** Anything a client sends that the broker cannot handle costs that
client its connection: a bogus frame length, a frame too short to answer, any
exception from its request. A failed `accept()` is logged and does not cancel the
listening key.

## 10. Failure modes

| Event | Outcome |
|---|---|
| SIGKILL / OOM kill | Page cache survives. Recovery truncates any torn record after the recovery point. Every acknowledged record survives. `CrashRecoveryTest` does this four times under load. |
| Power loss, `ack=fsynced` or `always` | Every acknowledged record survives: the ack waited for the fsync. |
| Power loss, `batch` | Up to 10,000 records or 1 s per partition lost; recovery truncates the damaged tail. |
| fsync returns an error | That log goes read-only; waiting acks get `ERR_STORAGE`; restart required. |
| Disk full on append | The produce fails with `ERR_STORAGE`; nothing is acknowledged. |
| Corrupt index file | Detected by the sanity check; rebuilt from the log. |
| Corrupt or missing recovery point | Treated as zero; everything is verified. |
| Malformed or hostile request | Error code, or that connection is closed. The broker keeps serving. |
| Slow or stalled consumer | Its outbox fills, its reads pause; nobody else is affected. |

## 11. Compared with Kafka

| | loglet | Kafka |
|---|---|---|
| Storage | segments + sparse offset index | same, plus a time index and a transaction index |
| Index interval | 4 KiB | `log.index.interval.bytes` = 4096 |
| Default segment | 128 MiB | 1 GiB |
| Zero-copy fetch | `transferTo` | `transferTo` (unless TLS) |
| Recovery | recovery point per partition, verify above it | recovery-point checkpoint + clean-shutdown marker |
| Flush defaults | `batch`: 10k records or 1 s | never by default; relies on replication |
| Durable ack | `ack=fsynced`, group-committed | `acks=all` means replicated, not fsynced |
| Retention | time/size, whole segments, delayed delete | same (`log.retention.*`, `file.delete.delay.ms`) |
| Compaction | offsets log only, by snapshot | any topic, background cleaner |
| Long poll | `maxWaitMs` | `fetch.max.wait.ms` + `fetch.min.bytes` |
| Threads | 1 I/O thread + flusher + housekeeping | acceptor + N network threads + M I/O threads |
| Replication | none | leader/follower, ISR |

The difference that matters most is the last row. Kafka's durability story is
replication: an acknowledged write is on several machines, so it does not need to
fsync. loglet has one machine, so its durability story has to be fsync, which is why
group commit matters here and is absent from Kafka's defaults.

## 12. Concepts worth knowing first

In roughly the order the code needs them:

1. **The page cache.** `write()` copies into kernel memory and returns; the kernel
   writes back later. A process crash does not lose the page cache; a power cut does.
2. **fsync / fdatasync.** `FileChannel.force(false)` is fdatasync: data plus the
   metadata needed to read it back (such as file size), not timestamps. Expensive
   because it waits for the device.
3. **Sequential vs random I/O.** Why an append-only log beats in-place updates even
   on SSDs (no read-modify-write, no page splits, friendlier to the FTL).
4. **Syscall cost and batching.** Per-request overhead dominates small requests;
   batching amortises it. The benchmark's 1 → 500 batch row is this.
5. **Zero-copy.** `read()` + `write()` copies disk → kernel → user → kernel → NIC.
   `sendfile` keeps it in the kernel. Only possible because the disk format is the
   wire format.
6. **Non-blocking I/O.** `Selector`, readiness vs completion, partial reads and
   writes, why `OP_WRITE` must not stay registered.
7. **`ByteBuffer`.** position / limit / capacity, `flip`, `compact`, `slice`,
   absolute vs relative gets. Most I/O bugs are buffer-state bugs.
8. **Checksums.** CRC32C, why per record, and what a CRC proves (these bytes are the
   ones written) and does not (that they describe a sane record).
9. **Crash consistency.** Torn writes, why a file's size can be ahead of its
   contents after a power cut, why derived files (indexes) need their own
   validation.
10. **Group commit.** Amortising fsync across waiters; leader/follower batching in
    databases.
11. **Delivery semantics.** loglet is at-least-once: a consumer that processes and
    then crashes before committing re-reads. Exactly-once needs idempotent
    producers or transactions.

## References

- Kafka design — persistence and the page cache: https://kafka.apache.org/44/design/design/#dont-fear-the-filesystem
- Kafka design — efficiency, batching and `sendfile`: https://kafka.apache.org/44/design/design/#efficiency
- Kafka implementation — log, reads, deletes, guarantees: https://kafka.apache.org/44/implementation/log/
- Kafka `LogLoader.recoverLog()` (recovery from the recovery point): https://github.com/apache/kafka/blob/94e4c9f95216d90be0ec0d0e2029f71e851e4ea2/storage/src/main/java/org/apache/kafka/storage/internals/log/LogLoader.java#L456-L511
- Kafka `LogManager` (recovery-point checkpoint, clean shutdown marker): https://github.com/apache/kafka/blob/94e4c9f95216d90be0ec0d0e2029f71e851e4ea2/storage/src/main/java/org/apache/kafka/storage/internals/log/LogManager.java#L623-L640
- Kafka `OffsetIndex` ("this index may be sparse"): https://github.com/apache/kafka/blob/94e4c9f95216d90be0ec0d0e2029f71e851e4ea2/storage/src/main/java/org/apache/kafka/storage/internals/log/OffsetIndex.java#L30
- Kafka broker configuration defaults: https://kafka.apache.org/44/configuration/broker-configs/
- PostgreSQL WAL configuration and group commit (`commit_delay`): https://www.postgresql.org/docs/current/wal-configuration.html
- MySQL binary log group commit (WL#5223): https://dev.mysql.com/worklog/task/?id=5223
- LWN, "PostgreSQL's fsync() surprise" (2018): https://lwn.net/Articles/752063/
- PostgreSQL wiki, Fsync Errors: https://wiki.postgresql.org/wiki/Fsync_Errors
- Rebello et al., "Can Applications Recover from fsync Failures?", USENIX ATC '20: https://www.usenix.org/conference/atc20/presentation/rebello
- Pillai et al., "All File Systems Are Not Created Equal", OSDI '14: https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai
- `sendfile(2)`: https://man7.org/linux/man-pages/man2/sendfile.2.html
- `FileChannel.transferTo`: https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/nio/channels/FileChannel.html#transferTo(long,long,java.nio.channels.WritableByteChannel)
- `java.util.zip.CRC32C`: https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/zip/CRC32C.html
- Jay Kreps, *I Heart Logs* (O'Reilly, 2014), the book form of "The Log: What every software engineer should know about real-time data's unifying abstraction": https://www.oreilly.com/library/view/i-heart-logs/9781491909379/
