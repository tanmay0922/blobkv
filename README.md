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
| `SET key value` | `OK` |
| `GET key` | the value, or nil |
| `DEL key [key ...]` | number of keys removed |
| `EXISTS key [key ...]` | number of keys that exist |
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
- [ ] **4. Group commit**: one writer per shard, batching many writes into one transaction
- [ ] **5. Compression**: zstd
- [ ] **6. Expiry**: `SET … EX`, `TTL`, chunked background cleanup
- [ ] **7. Benchmarks**: 1 shard vs. many, with charts
- [ ] **8. Cluster mode**: hash slots and `MOVED` redirects across nodes

## Benchmarks

Apple M5 MacBook Air (10 cores), `redis-benchmark`, server and client on the same machine.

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
