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
./blobkv                     # listens on 127.0.0.1:6380, stores data in ./data/blobkv.db

redis-cli -p 6380 SET name tanmay   # OK
redis-cli -p 6380 GET name          # "tanmay"
```

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `127.0.0.1:6380` | address to listen on |
| `-data` | `data` | directory for the database file |
| `-memory` | off | keep data in memory only (lost on exit) |
| `-debug` | off | debug logging |

You can inspect the data with the standard `sqlite3` tool:

```sh
sqlite3 data/blobkv.db "SELECT CAST(key AS TEXT), length(data) FROM blobs"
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
| `internal/store` | The `Store` interface: `Memory` (a Go map) and `SQLite` |

### Storage (SQLite)

- One table, `blobs(key BLOB PRIMARY KEY, data BLOB, created_at, updated_at)`.
- **WAL mode** with `synchronous=NORMAL`: commits are appended to a write-ahead log and
  merged into the main file later. The database can never be corrupted, but a power cut may
  lose the last few commits, an acceptable trade-off for non-critical blobs.
- **One writer connection, many reader connections.** SQLite allows only one writer at a
  time, so writes queue in Go instead of failing with "database is locked", while reads run
  in parallel. This single writer is the bottleneck that steps 3 and 4 remove.
- Uses [modernc.org/sqlite](https://pkg.go.dev/modernc.org/sqlite), a pure-Go SQLite, so
  the build needs no C compiler and produces one static binary.

## Roadmap

- [x] **1. Redis protocol server**: RESP parsing, core commands, pipelining, graceful shutdown (in-memory store)
- [x] **2. SQLite storage**: data survives restarts (WAL mode)
- [ ] **3. Sharding**: spread keys over N SQLite files with consistent hashing
- [ ] **4. Group commit**: one writer per shard, batching many writes into one transaction
- [ ] **5. Compression**: zstd
- [ ] **6. Expiry**: `SET … EX`, `TTL`, chunked background cleanup
- [ ] **7. Benchmarks**: 1 shard vs. many, with charts
- [ ] **8. Cluster mode**: hash slots and `MOVED` redirects across nodes

## Benchmarks

Apple M5 MacBook Air, `redis-benchmark -c 50` (50 parallel clients), server and client on
the same machine.

| Store | Value size | SET/s | SET p50 | GET/s | GET p50 |
|---|---|---|---|---|---|
| memory | 3 B | 173,010 | 0.15 ms | 174,825 | 0.16 ms |
| SQLite, 1 file | 3 B | 44,248 | 0.72 ms | 147,710 | 0.19 ms |
| memory | 64 KB | 65,574 | 0.37 ms | 96,618 | 0.18 ms |
| SQLite, 1 file | 64 KB | **7,337** | **5.0 ms** | 50,378 | 0.72 ms |

Reads stay fast (parallel readers); **writes are the bottleneck**, because every SET waits
its turn for the single writer and commits on its own. With 64 KB values, blobkv's single
SQLite file lands close to the single-shard figure in Zerodha's post (7,740 SET/s).
Sharding (step 3) and group commit (step 4) target exactly this.

Pipelined, in-memory (`-P 16`): ~2.1 million requests/s, showing the protocol layer
itself is not the limit.

## Development

```sh
go test -race ./...
go vet ./...
```

## License

MIT
