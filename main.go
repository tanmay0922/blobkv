// Command blobkv is a small blob store that speaks the Redis protocol.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tanmay0922/blobkv/internal/cluster"
	"github.com/tanmay0922/blobkv/internal/server"
	"github.com/tanmay0922/blobkv/internal/store"
)

func main() {
	// Port 6380 rather than Redis's 6379, so blobkv can run next to a real Redis.
	addr := flag.String("addr", "127.0.0.1:6380", "address to listen on")
	dataDir := flag.String("data", "data", "directory for the shard database files")
	shards := flag.Int("shards", 16, "number of SQLite shard files (fixed once data is written)")
	compress := flag.Bool("compress", true, "compress values with zstd when that saves space")
	cleanupEvery := flag.Duration("cleanup-interval", time.Second, "how often expired keys are removed from disk")
	cleanupChunk := flag.Int("cleanup-chunk", 1000, "expired rows deleted per cleanup step")
	checkpoint := flag.String("checkpoint", "inline", "WAL checkpointing: inline (SQLite default), background (experimental) or off (experiments only)")
	pprofAddr := flag.String("pprof", "", "serve Go profiling endpoints on this address, e.g. 127.0.0.1:6060")
	clusterSpec := flag.String("cluster", "", "run as one node of a cluster: slot map like 127.0.0.1:7001=0-5460,127.0.0.1:7002=5461-10922,127.0.0.1:7003=10923-16383")
	clusterSelf := flag.String("cluster-self", "", "this node's address in the slot map (default: -addr)")
	replicaOf := flag.String("replicaof", "", "start as a read-only replica of this primary (host:port)")
	memory := flag.Bool("memory", false, "keep data in memory only (lost on exit)")
	debug := flag.Bool("debug", false, "enable debug logging")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	var st store.Store
	if *memory {
		st = store.NewMemory()
		log.Info("using in-memory store")
	} else {
		s, err := store.OpenSharded(*dataDir, *shards, store.Options{
			Compress:        *compress,
			CleanupInterval: *cleanupEvery,
			CleanupChunk:    *cleanupChunk,
			Checkpoint:      store.CheckpointMode(*checkpoint),
		})
		if err != nil {
			log.Error("could not open database", "dir", *dataDir, "err", err)
			os.Exit(1)
		}
		st = s
		log.Info("using sharded SQLite store", "dir", *dataDir, "shards", s.NumShards(), "compress", *compress)
	}
	defer st.Close()

	if *pprofAddr != "" {
		// net/http/pprof registers /debug/pprof/ handlers: CPU and memory
		// profiles that show where the server spends its time.
		go func() {
			log.Info("pprof listening", "addr", *pprofAddr)
			if err := http.ListenAndServe(*pprofAddr, nil); err != nil {
				log.Error("pprof server failed", "err", err)
			}
		}()
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Error("could not listen", "addr", *addr, "err", err)
		os.Exit(1)
	}

	srv := server.New(st, log)
	if *clusterSpec != "" {
		self := *clusterSelf
		if self == "" {
			self = *addr
		}
		c, err := cluster.Parse(*clusterSpec, self)
		if err != nil {
			log.Error("bad cluster configuration", "err", err)
			os.Exit(1)
		}
		srv.WithCluster(c)
		log.Info("cluster mode", "self", self, "slots", fmt.Sprintf("%d-%d", c.Me().Start, c.Me().End), "nodes", len(c.Nodes))
	}

	if *replicaOf != "" {
		if err := srv.StartReplica(*replicaOf); err != nil {
			log.Error("cannot start as a replica", "err", err)
			os.Exit(1)
		}
		log.Info("replica mode", "primary", *replicaOf)
	}

	// On Ctrl-C or SIGTERM, shut down cleanly: stop accepting, close clients.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		log.Info("shutting down")
		srv.Close()
	}()

	log.Info("blobkv listening", "addr", ln.Addr().String())
	if err := srv.Serve(ln); err != nil {
		log.Error("server stopped", "err", err)
		srv.Close()
		os.Exit(1)
	}
	srv.Close() // waits for open connections to finish closing
	log.Info("bye")
}
