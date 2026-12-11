# blobkv

[![CI](https://github.com/tanmay0922/blobkv/actions/workflows/ci.yml/badge.svg)](https://github.com/tanmay0922/blobkv/actions/workflows/ci.yml)

A high-performance blob store that speaks the Redis protocol, built step by step in Go.

Any Redis client (`redis-cli`, go-redis, redis-py, …) can talk to it. The goal is to store
millions of blobs (JSON documents, files, cached values) from a few KB to several MB, with
low latency under heavy write load, using **SQLite shards, group commit and compression**.

Inspired by Zerodha's engineering post
[High-performance distributed blob storage](https://zerodha.tech/blog/high-performance-distributed-blob-storage/)
and their project [Blobasaur](https://github.com/iamd3vil/blobasaur). blobkv is an
independent implementation written from scratch as a learning project.

## Quick start

```sh
go build -o blobkv .
./blobkv                     # listens on 127.0.0.1:6380, stores data in ./data/shard-*.db

redis-cli -p 6380 SET name tanmay   # OK
redis-cli -p 6380 GET name          # "tanmay"
```

### With Docker

```sh
docker build -t blobkv .
docker run -p 6380:6380 -v blobkv-data:/data blobkv

# or a 3-node cluster on ports 7001-7003:
docker compose -f deploy/docker-compose.yml up -d --build
redis-cli -c -p 7001 SET foo bar
```

The image is a static binary on a distroless base (no shell, runs as non-root).
CI builds it on every push, starts the 3-node cluster, and checks redirects, TTLs, a load
test through go-redis's cluster client and a restart.

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `127.0.0.1:6380` | address to listen on |
| `-data` | `data` | directory for the shard files |
| `-shards` | `16` | number of SQLite shard files (fixed once data is written) |
| `-compress` | `true` | compress values with zstd when that saves space |
| `-cleanup-interval` | `1s` | how often expired keys are removed from disk |
| `-cleanup-chunk` | `1000` | expired rows deleted per cleanup step |
| `-checkpoint` | `inline` | WAL checkpointing: `inline` (SQLite default), `background` (experimental), `off` (experiments only) |
| `-cluster` | off | run as one node of a cluster, given the full slot map (see [Cluster mode](#cluster-mode)) |
| `-cluster-self` | `-addr` | this node's address in the slot map |
| `-pprof` | off | serve Go CPU/memory profiles, e.g. `127.0.0.1:6060` |
| `-replicaof` | off | start as a read-only replica of this primary (`host:port`) |
| `-memory` | off | keep data in memory only (lost on exit) |
| `-debug` | off | debug logging |

You can inspect the data with the standard `sqlite3` tool:

```sh
sqlite3 data/shard-000.db "SELECT CAST(key AS TEXT), length(data) FROM blobs"
```

## Supported commands

| Command | Reply |
|---|---|
| `PING [message]` | `PONG`, or the message |
| `ECHO message` | the message |
| `SET key value [EX s \| PX ms \| EXAT unix-s \| PXAT unix-ms \| KEEPTTL]` | `OK` |
| `SETEX key seconds value`, `PSETEX key ms value` | `OK` |
| `GET key` | the value, or nil |
| `DEL key [key ...]` | number of keys removed |
| `EXISTS key [key ...]` | number of keys that exist |
| `EXPIRE key s`, `PEXPIRE key ms`, `EXPIREAT key unix-s`, `PEXPIREAT key unix-ms` | 1 if set, 0 if the key doesn't exist; a past time deletes the key |
| `TTL key`, `PTTL key` | seconds / ms left; -1 = no expiry, -2 = no such key |
| `PERSIST key` | 1 if an expiry was removed, else 0 |
| `INFO` | server statistics: batching, compression, expiry, commit/queue latency, WAL |
| `CLUSTER SLOTS \| NODES \| INFO \| MYID \| KEYSLOT key` | cluster map and slot lookup |
| `READONLY`, `READWRITE` | `OK` (accepted for cluster clients) |
| `REPLICAOF host port`, `REPLICAOF NO ONE` | become a replica of a primary / promote a replica to primary (`SLAVEOF` also works) |
| `QUIT` | `OK`, then closes the connection |

Values are binary-safe: any bytes, up to 64 MiB.

## How it works

```
client ──TCP──▶ resp.Reader ──▶ dispatch ──▶ store.Store ──▶ resp.Writer ──▶ client
               (parse command)  (run it)    (keep the data)  (format reply)
```

| Package | Job |
|---|---|
| `internal/resp` | Reads commands and writes replies in RESP, the Redis wire format |
| `internal/server` | Accepts connections (one goroutine each), runs commands, supports pipelining |
| `internal/repl` | Primary → replica replication: snapshot, then a stream of writes |
| `internal/cluster` | Hash slots (CRC16 + hash tags) and the static slot map |
| `internal/store` | The `Store` interface: `Memory` (a Go map), `SQLite` (one file) and `Sharded` (many files) |

### Sharding

Keys are spread over N SQLite files (`shard-000.db` … `shard-015.db`). Each shard has its own
writer, so N writes can happen at once instead of queueing behind one.

```
SET user:1 ─▶ ShardOf("user:1", 16) =  1 ─▶ shard-001.db
SET user:2 ─▶ ShardOf("user:2", 16) = 12 ─▶ shard-012.db
```

`ShardOf` = FNV-1a + SplitMix64 finalizer, then
[jump consistent hashing](https://arxiv.org/abs/1406.2294). Compared with `hash % n`, adding
a shard moves only the keys the new shard needs (measured on 100,000 keys):

| Shards | Jump hash moves | `hash % n` moves |
|---|---|---|
| 4 → 5 | 19.8% | 80.1% |
| 8 → 9 | 11.2% | 88.9% |
| 16 → 17 | 5.9% | 94.1% |

`meta.json` records the shard count; restarting with a different `-shards` is refused, so
keys are never looked up in the wrong file. A multi-key `DEL` is atomic per shard, not across
shards (the same rule Redis Cluster has across slots).

### Group commit

Each shard has one writer goroutine. `SET` and `DEL` go into a bounded queue; the writer
takes everything that is waiting (up to 256 writes or 32 MiB) and commits it as **one
transaction**, then wakes every caller in the batch.

```
callers ─▶ [ queue: SET SET DEL SET … ] ─▶ writer: BEGIN; SET; SET; DEL; SET; COMMIT ─▶ reply to all
```

No timer is involved: batches form while the previous commit is running, so an idle server
commits a lone write immediately and a busy one batches automatically. A write is
acknowledged only after its batch commits, so a successful `SET` is visible to every later
`GET`. A multi-key `DEL` runs inside a savepoint, so it stays all-or-nothing within its shard.
`INFO` shows `write_ops`, `write_batches` and `avg_batch_size`.

### Compression

Values of 512 bytes or more are compressed with [zstd](https://github.com/klauspost/compress)
(pure Go, level ≈ 3). If compression would save less than 1/8 of the size (random or
already-compressed data such as images), the value is stored raw instead.

- **Compression runs in the client's goroutine, not the shard writer**, so it uses all CPU
  cores at once; the single writer per shard only does SQLite work. Decompression likewise
  runs in the reading goroutine.
- **Every row records its own encoding** (`enc`: 0 = raw, 1 = zstd, plus `raw_size`), so
  compression can be switched on or off at any time and old data stays readable. Databases
  from before this column existed are upgraded in place with `ALTER TABLE`.
- Decompression output is capped at 256 MiB, to refuse "zip bombs".
- `INFO` shows `bytes_in`, `bytes_stored` and `compression_ratio`.

### Expiry (TTL)

- Each row has `expires_at` (Unix ms, `NULL` = never). **Every read checks it**, so a key
  disappears the moment it expires, even before it is physically deleted.
- A **partial index** (`WHERE expires_at IS NOT NULL`) holds only keys that have an expiry,
  so keys without one add no index cost. A test checks the cleanup query plan uses it.
- **Background cleanup** runs every second per shard and deletes expired rows **in chunks of
  1,000, each chunk a separate item in the shard's write queue**. Normal writes slot in
  between chunks, and cleanup never competes with the writer for SQLite's write lock.
- Writes treat an expired-but-not-yet-deleted row as missing: `DEL` returns 0, `EXPIRE`
  returns 0, `SET … KEEPTTL` starts a fresh key with no expiry.
- The in-memory store does the same lazily, plus Redis-style random sampling on writes.

**Why chunks matter**: 400,000 keys expiring at once while 64 clients write 4 KB JSON
(4 shards):

| Cleanup | SET/s | p99 | p99.9 | max |
|---|---|---|---|---|
| nothing expiring (baseline) | 58,861 | 7.9 ms | 9.1 ms | 11.9 ms |
| one big `DELETE` per shard | 55,797 | 7.9 ms | 45.1 ms | **160.0 ms** |
| chunks of 1,000 (default) | 50,421 | 10.2 ms | 23.5 ms | **51.7 ms** |
| chunks of 200 | 45,381 | 12.0 ms | 16.9 ms | **31.7 ms** |

One big delete holds a shard's writer for ~100k rows, so writes queued behind it wait up to
160 ms. Chunking cuts the worst case 3–5×, but the total cleanup work is the same, so it
spreads out as a small cost on throughput and p99. Smaller chunks trade more throughput for
a lower worst case. (Zerodha hit the same problem: their p99 spiked to 30–50 ms until they
moved cleanup into the writer and chunked it.)

### Cluster mode

blobkv speaks the [Redis Cluster](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
protocol, so cluster-aware clients (go-redis `ClusterClient`, `redis-cli -c`, redis-py's
`RedisCluster`) work unchanged.

```sh
SLOTS="127.0.0.1:7001=0-5460,127.0.0.1:7002=5461-10922,127.0.0.1:7003=10923-16383"
./blobkv -addr 127.0.0.1:7001 -data data-1 -cluster "$SLOTS" &
./blobkv -addr 127.0.0.1:7002 -data data-2 -cluster "$SLOTS" &
./blobkv -addr 127.0.0.1:7003 -data data-3 -cluster "$SLOTS" &

redis-cli -p 7001 SET foo bar      # MOVED 12182 127.0.0.1:7003
redis-cli -c -p 7001 SET foo bar   # OK  (redis-cli follows the redirect)
```

Routing has two levels:

```
key ─▶ CRC16(key) % 16384 = slot ─▶ node that owns the slot      (which machine)
                                 ─▶ ShardOf(key, 16) = shard     (which SQLite file on it)
```

- **Slots** use CRC-16/XMODEM with Redis's **hash tags**: in `{user1000}.following` only
  `user1000` is hashed, so related keys share a slot. Slot values are tested against a real
  Redis server's `CLUSTER KEYSLOT`.
- A node asked for a key in another node's slot replies **`MOVED <slot> <host:port>`**;
  clients retry there and update their map. **`CLUSTER SLOTS`** gives clients the whole map
  in one request.
- Multi-key commands (`DEL`, `EXISTS`) need all keys in one slot, else **`CROSSSLOT`**.
- The slot map is **static**: every node gets the same `-cluster` value, which must cover
  slots 0–16383 exactly once, and nodes refuse to start otherwise. There is no gossip,
  automatic failover, and moving slots between nodes is not supported
  (Zerodha's Blobasaur makes the same trade-offs).
- Tested with go-redis's `ClusterClient` against 3 in-process nodes: 600 keys, each found on
  exactly the node that owns its slot (201 / 197 / 202 per node).

On one laptop, 3 nodes share the same CPU, so throughput matches a single node (13.2k SET/s
plus 13.4k GET/s in the 50/50 test, writes split 11,717 / 11,685 / 11,664). The point of the
cluster is more machines: each node added brings its own CPU, disk and memory.

### Replication

A replica keeps a full copy of a primary and serves reads; if the primary's machine dies,
`REPLICAOF NO ONE` promotes the replica and clients switch to it.

```sh
./blobkv -addr 127.0.0.1:6380 -data primary
./blobkv -addr 127.0.0.1:6381 -data replica -replicaof 127.0.0.1:6380
redis-cli -p 6381 INFO replication   # role:slave, master_link_status:up
```

How it works, like Redis's own replication:

1. The replica connects and sends `REPLSYNC`. The primary sends a **snapshot of every key**,
   then **streams every later write**, as ordinary RESP commands over the same connection.
2. **No gap and no duplicate between the two.** The cut is taken inside each shard's writer
   goroutine, between two batches: it opens a SQLite read transaction there (which keeps
   seeing exactly that state while writes go on) and from the next batch on forwards every
   commit to the replica. The snapshot is then read at leisure without blocking writes.
3. **Values travel as stored**, usually zstd-compressed: ~5× fewer bytes on the network,
   and the replica never compresses anything.
4. **A slow replica never slows the primary.** Writes wait for replicas in a buffer
   (256 MiB); a replica further behind is disconnected and resyncs. The primary's writer
   never blocks on the network.
5. **Replicas are read-only** (`READONLY` error, as in Redis), expire keys on their own, and
   reconnect by themselves after a network or primary failure; every reconnection is a full
   resync.

Trade-offs, stated plainly: replication is **asynchronous** (the primary acknowledges a
write before replicas have it, so a crashed primary can lose its last writes), there is no
partial resync from a backlog, replicas cannot have replicas, and failover is manual.

Tested by a consistency test that runs 8 writers (SET, SET with TTL, KEEPTTL, DEL, EXPIRE,
PERSIST) while a replica subscribes mid-stream, then compares every key's value and expiry
(passes 10/10 runs at ~25k writes each), plus end-to-end tests over TCP with go-redis
(snapshot, live writes, READONLY, promotion, resync after a primary restart).

Measured on the laptop (64 KB values, 32 clients, SET only): a replica synced 15,483 keys
(≈1 GB of data) in **343 ms**, then applied 30,000 live writes with 0 errors; all 20,000
values matched byte for byte. The primary ran at 20.5k SET/s alone and 15.2k with a replica
process on the **same machine**; with a replica that only discards the stream it ran at
~20.7k, so nearly all of that drop is the replica competing for the laptop's CPU and disk,
not the cost of replication on the primary.

### Storage (SQLite, per shard)

- One table, `blobs(key BLOB PRIMARY KEY, data BLOB, created_at, updated_at)`.
- **WAL mode** with `synchronous=NORMAL`: commits are appended to a write-ahead log and
  merged into the main file later. The database can never be corrupted, but a power cut may
  lose the last few commits, an acceptable trade-off for non-critical blobs.
- **One writer connection, many reader connections.** SQLite allows only one writer at a
  time, so writes queue in Go instead of failing with "database is locked", while reads run
  in parallel. Reader connections are shared out between shards.
- Uses [modernc.org/sqlite](https://pkg.go.dev/modernc.org/sqlite), a pure-Go SQLite, so
  the build needs no C compiler and produces one static binary.

## Roadmap

- [x] **1. Redis protocol server**: RESP parsing, core commands, pipelining, graceful shutdown (in-memory store)
- [x] **2. SQLite storage**: data survives restarts (WAL mode)
- [x] **3. Sharding**: spread keys over N SQLite files with consistent hashing
- [x] **4. Group commit**: one writer per shard, batching many writes into one transaction
- [x] **5. Compression**: zstd
- [x] **6. Expiry**: `SET … EX`, `TTL`, chunked background cleanup
- [x] **7. Benchmarks**: every step compared, charts, p99 investigation (checkpoints, GC, CPU profile)
- [x] **8. Cluster mode**: hash slots, hash tags, `MOVED`/`CROSSSLOT`, `CLUSTER SLOTS`; works with standard cluster clients
- [x] **9. Replication**: snapshot + write stream with a consistent cut, read-only replicas, manual failover

## Benchmarks

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/bench-dark.svg">
  <img alt="Writes per second, write latency p50 and p99, and disk used for each step of blobkv" src="docs/bench-light.svg">
</picture>

Every step built from its own commit and run under the same workload
(`bench/compare_steps.sh`, then `uv run --with matplotlib bench/charts.py`). 64 clients,
30,000 requests of ~67 KB realistic JSON, median of 3 runs. "Mixed" is 50% SET / 50% GET.

| Step | SET/s | SET p50 | SET p99 | Mixed SET/s | Mixed GET/s | GET p99 | Disk |
|---|---|---|---|---|---|---|---|
| 1. memory only | 77,076 | 0.71 ms | 3.1 ms | 25,690 | 26,031 | 6.5 ms | — |
| 2. SQLite (1 file) | 6,242 | 7.54 ms | 46.4 ms | 5,365 | 5,454 | 0.2 ms | 0.98 GB |
| 3. + 16 shards | 11,152 | 2.25 ms | 35.3 ms | 9,734 | 9,858 | 2.5 ms | 1.02 GB |
| 4. + group commit | 10,696 | 2.70 ms | 33.9 ms | 9,631 | 9,757 | 2.9 ms | 1.03 GB |
| 5. + zstd | 19,440 | 1.96 ms | 16.9 ms | 13,212 | 13,414 | 9.2 ms | 204 MB |
| 6. + TTL | 18,160 | 2.22 ms | 16.8 ms | 13,350 | 13,589 | 8.4 ms | 203 MB |
| 7. current | 18,705 | 2.41 ms | 16.6 ms | 13,207 | 13,476 | 7.8 ms | 204 MB |

- **Persistence costs 12×** (step 1 → 2). Each later step wins some of it back: sharding
  (1.8×), then compression (1.7×), for **3× the step-2 write throughput, 3.8× lower write
  p50, 2.8× lower write p99 and 5× less disk**.
- **Group commit (step 4) does nothing for this workload**: with 16 shards, batches average
  ~1.3 writes. It pays off with fewer shards or smaller values (see step 4 below).
- Steps 6 and 7 added features, not speed, and cost none (within run-to-run noise).

### Step 7: where does p99 come from?

Steps 5 and 6 left write p99 near 15 ms while p50 was 2 ms. I tested suspects one at a time.
New `INFO` fields made this possible: `commit_p50/p99/max_ms`, `queue_wait_p50/p99/max_ms`,
`checkpoints`, `wal_bytes`.

**Suspect 1: WAL checkpoints.** By default the commit that pushes the WAL past ~4 MB copies
it into the database file before returning. Same workload, 60k writes, three modes:

| `-checkpoint` | client p99 | commit p99 | commit max | WAL size at end |
|---|---|---|---|---|
| inline (SQLite default) | 15.5 ms | 6.8 ms | 34.6 ms | 67 MB |
| off (never) | 12.2 ms | 4.7 ms | 33.5 ms | 1.4 GB |
| background (separate connection) | 13.9 ms | 5.0 ms | 21.1 ms | 1.1 GB |

Checkpoints are part of it but not most: p99 stays at 12 ms with no checkpoints at all.
Background checkpointing cut the worst commit, but the WAL only restarts once it has been
copied completely, which rarely happens under constant writes, so it grew to ~70 MB per
shard. **Inline stays the default**; background is an experimental option, capped at 64 MB
per shard.

**Suspect 2: the Go garbage collector.** 1.4 GB/s of 64 KB buffers means ~80 GC cycles per
second. `GOGC=400` cut GC cycles 4× (239 → 58) but p99 only moved 14.0 → 13.4 ms.

**Suspect 3: CPU.** The server used **8 of 10 cores**. A CPU profile (`-pprof`) showed:

| Where server CPU goes | Share |
|---|---|
| zstd compression | 23% |
| `fcntl` locks on SQLite's shared-memory file (every transaction begin/commit) | 21% |
| `pwrite` to the WAL | 19% |
| reading requests from sockets | 15% |
| `pread` | 8% |
| `fsync` | 2% |

**Conclusion.** Inside the store a typical write takes ~0.2 ms (0.02 ms queued + 0.17 ms
commit). The 2 ms client p50 is mostly CPU contention with the load generator on the same
laptop. The p99 is **queueing**: most commits take 0.17 ms, but an occasional slow one
(5–10 ms, partly checkpoints) makes the writes queued behind it on that shard wait; queue
wait p99 (8–12 ms) plus commit time ≈ client p99. Shard count doesn't change it:

| Shards | SET/s | p99 | avg batch | server CPU |
|---|---|---|---|---|
| 2 | 15,774 | 15.5 ms | 4.8 | 520% |
| 4 | 18,165 | 15.6 ms | 2.4 | 655% |
| 8 | 20,700 | 15.1 ms | 1.7 | 773% |
| 16 | 21,110 | 13.9 ms | 1.4 | 770% |

Ideas not pursued: C SQLite through CGo (faster, but loses the single static binary),
`unix-excl` locking to skip `fcntl`, and running the load generator on another machine to
separate client and server CPU.

### Per-step measurements

Measured at the time of each step (different tools and settings, so compare within a table,
not across them).

`cmd/loadgen` sends **realistic JSON chart layouts** (studies, drawings, random prices and
timestamps) through the standard [go-redis](https://github.com/redis/go-redis) client.
`redis-benchmark`'s `xxxx…` payload compresses ~1000× and would make compression look far
better than it is.

```sh
go run ./cmd/loadgen -clients 64 -n 30000 -size 65536 -writes 0.5
```

### Step 5: compression (16 shards, 64 clients, ~67 KB JSON, loadgen)

| Workload | Compression | SET/s | SET p50 / p99 | GET/s | GET p50 / p99 |
|---|---|---|---|---|---|
| SET only | off | 12,084 | 2.70 / 22.9 ms | | |
| SET only | **zstd** | **19,212** | **2.20 / 15.4 ms** | | |
| 50/50 | off | 9,017 | 3.20 / 27.9 ms | 9,171 | 0.41 / 4.6 ms |
| 50/50 | **zstd** | **12,693** | **2.19 / 16.6 ms** | **12,931** | 0.90 / 9.0 ms |

- Realistic JSON compresses **5.2×** (Zerodha reported ~11× on their production data).
- **Write throughput +59%**, p99 write latency −33%: about 5× fewer bytes go through the WAL
  and checkpoints.
- **Disk: 1.5 GB → 263 MB** for the same data.
- GET latency per request rises (decompression costs ~38 µs per 64 KB), but total GET
  throughput still goes up because less data competes for the disk and page cache.
- One shard with compression (13,496 SET/s) beats 16 shards without it (12,084).
- Micro-benchmarks: compress ~840 MB/s, decompress ~1.76 GB/s per core.

The following earlier steps used `redis-benchmark`:

### Step 4: group commit (64 parallel clients, SET only)

Step 3 and step 4 binaries benchmarked back to back:

| Shards | Value | Step 3 SET/s | Step 4 SET/s | Change | Avg batch |
|---|---|---|---|---|---|
| 1 | 3 B | 40,363 | **96,946** | **2.4×** | 15.1 |
| 1 | 64 KB | 6,228 | 7,673 | +23% | 32.0 |
| 16 | 3 B | 98,377 | 105,988 | +8% | 1.3 |
| 16 | 64 KB | 12,474 | 15,167 | +22% | 1.7 |

What this shows:

- **Small writes, one shard: 2.4×.** The cost of a commit dominates, so sharing it across
  ~15 writes pays off. Group commit alone reaches what 16 shards did.
- **16 shards: batches stay tiny** (64 clients ÷ 16 shards ≈ 4 waiting per shard, and the
  writers keep up), so there is little to batch. Gains are within run-to-run noise.
- **64 KB writes gain little anywhere.** At ~15,000 × 64 KB ≈ 1 GB/s, the cost is writing the
  bytes themselves (to the WAL and again at checkpoint), not the commits. Batching can't
  shrink bytes; **compression (step 5) can.**
- With `synchronous=FULL`, or disks with slower flushes than a MacBook's SSD, each commit
  costs far more, and group commit matters much more.

### Step 3: sharding (64 parallel clients)

| Shards | Value | SET/s | SET p50 | GET/s | GET p50 |
|---|---|---|---|---|---|
| 1 | 64 KB | 6,305 | 7.25 ms | 49,587 | 0.88 ms |
| 4 | 64 KB | 13,838 | 2.41 ms | 60,241 | 0.61 ms |
| 16 | 64 KB | **15,609** | **1.56 ms** | 46,012 | 0.63 ms |
| 1 | 3 B | 41,374 | 0.94 ms | 142,146 | 0.25 ms |
| 16 | 3 B | **104,058** | **0.38 ms** | 154,321 | 0.22 ms |

Sharding gives **2.5× the write throughput** and cuts typical write latency **4.6×** for
64 KB blobs. Reads barely change: WAL already lets them run in parallel. Going from 4 to 16
shards helps less, since each write still commits on its own; group commit (step 4)
targets that.

### Step 2: one SQLite file vs. memory (50 parallel clients)

| Store | Value size | SET/s | SET p50 | GET/s | GET p50 |
|---|---|---|---|---|---|
| memory | 3 B | 173,010 | 0.15 ms | 174,825 | 0.16 ms |
| SQLite, 1 file | 3 B | 44,248 | 0.72 ms | 147,710 | 0.19 ms |
| memory | 64 KB | 65,574 | 0.37 ms | 96,618 | 0.18 ms |
| SQLite, 1 file | 64 KB | 7,337 | 5.0 ms | 50,378 | 0.72 ms |

With 64 KB values, a single SQLite file lands close to the single-shard figure in Zerodha's
post (7,740 SET/s).

## Development

```sh
go test -race ./...
go vet ./...
```

## License

MIT
