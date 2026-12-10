# blobkv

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

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `127.0.0.1:6380` | address to listen on |
| `-data` | `data` | directory for the shard files |
| `-shards` | `16` | number of SQLite shard files (fixed once data is written) |
| `-compress` | `true` | compress values with zstd when that saves space |
| `-cleanup-interval` | `1s` | how often expired keys are removed from disk |
| `-cleanup-chunk` | `1000` | expired rows deleted per cleanup step |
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
| `INFO` | server statistics, including group-commit batch sizes |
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
- [ ] **7. Benchmarks**: 1 shard vs. many, with charts; investigate p99 spikes
- [ ] **8. Cluster mode**: hash slots and `MOVED` redirects across nodes

## Benchmarks

Apple M5 MacBook Air (10 cores), server and client on the same machine.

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
