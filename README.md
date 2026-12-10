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
./blobkv                     # listens on 127.0.0.1:6380

redis-cli -p 6380 SET name tanmay   # OK
redis-cli -p 6380 GET name          # "tanmay"
```

Flags: `-addr host:port` (default `127.0.0.1:6380`), `-debug`.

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
| `internal/store` | The `Store` interface and its implementations |

## Roadmap

- [x] **1. Redis protocol server**: RESP parsing, core commands, pipelining, graceful shutdown (in-memory store)
- [ ] **2. SQLite storage**: data survives restarts (WAL mode)
- [ ] **3. Sharding**: spread keys over N SQLite files with consistent hashing
- [ ] **4. Group commit**: one writer per shard, batching many writes into one transaction
- [ ] **5. Compression**: zstd
- [ ] **6. Expiry**: `SET … EX`, `TTL`, chunked background cleanup
- [ ] **7. Benchmarks**: 1 shard vs. many, with charts
- [ ] **8. Cluster mode**: hash slots and `MOVED` redirects across nodes

## Benchmarks

Step 1 (in-memory, Apple M5 MacBook Air, `redis-benchmark -n 100000 -c 50`), server and
client on the same machine:

| | Requests/s | p50 latency |
|---|---|---|
| SET | ~180,000 | 0.15 ms |
| GET | ~188,000 | 0.15 ms |
| SET, pipelined ×16 | ~2,100,000 | 0.21 ms |

These measure the network and protocol layer only; storage costs arrive in step 2.

## Development

```sh
go test -race ./...
go vet ./...
```

## License

MIT
