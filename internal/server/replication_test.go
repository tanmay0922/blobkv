package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/tanmay0922/blobkv/internal/payload"
	"github.com/tanmay0922/blobkv/internal/store"
)

type sqliteNode struct {
	srv    *Server
	addr   string
	client *redis.Client
	dir    string
	stop   func()
}

// startSQLiteServer runs a server backed by sharded SQLite in dir.
func startSQLiteServer(t *testing.T, dir string) *sqliteNode {
	t.Helper()
	st, err := store.OpenSharded(dir, 4, store.Options{Compress: true, CleanupInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	n := &sqliteNode{srv: srv, addr: ln.Addr().String(), dir: dir}
	n.client = redis.NewClient(&redis.Options{Addr: n.addr})
	stopped := false
	n.stop = func() {
		if stopped {
			return
		}
		stopped = true
		n.client.Close()
		srv.Close()
		<-done
		st.Close()
	}
	t.Cleanup(n.stop)
	return n
}

func info(t *testing.T, c *redis.Client, field string) string {
	t.Helper()
	s, err := c.Info(context.Background(), "replication").Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(s, "\r\n") {
		if v, ok := strings.CutPrefix(line, field+":"); ok {
			return v
		}
	}
	return ""
}

// waitFor polls until cond is true or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestReplicationEndToEnd(t *testing.T) {
	ctx := context.Background()
	primary := startSQLiteServer(t, t.TempDir())
	replica := startSQLiteServer(t, t.TempDir())
	p, r := primary.client, replica.client

	// Data written before the replica exists arrives in the snapshot.
	big := payload.Layout(1, 64<<10)
	for i := 0; i < 200; i++ {
		p.Set(ctx, fmt.Sprintf("before:%d", i), big, 0)
	}
	p.Set(ctx, "session", "x", time.Hour)

	if err := r.Do(ctx, "REPLICAOF", "127.0.0.1", strings.Split(primary.addr, ":")[1]).Err(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "initial sync", func() bool { return info(t, r, "master_link_status") == "up" })

	// Writes after the sync stream across.
	p.Set(ctx, "after", "v1", 0)
	p.Del(ctx, "before:0")
	p.Expire(ctx, "before:1", time.Hour)
	p.Persist(ctx, "session")
	waitFor(t, "live writes", func() bool { return r.Get(ctx, "after").Val() == "v1" && r.Exists(ctx, "before:0").Val() == 0 })

	if got := r.Get(ctx, "before:199").Val(); got != string(big) {
		t.Fatalf("snapshot value differs: %d bytes, want %d", len(got), len(big))
	}
	if ttl := r.TTL(ctx, "before:1").Val(); ttl < 59*time.Minute {
		t.Fatalf("EXPIRE not replicated: TTL %v", ttl)
	}
	waitFor(t, "PERSIST", func() bool { return r.TTL(ctx, "session").Val() == -1 })

	// The replica is read-only.
	if err := r.Set(ctx, "k", "v", 0).Err(); err == nil || !strings.HasPrefix(err.Error(), "READONLY") {
		t.Fatalf("write on replica: got %v, want READONLY", err)
	}
	if got := info(t, p, "connected_slaves"); got != "1" {
		t.Fatalf("primary reports connected_slaves:%s", got)
	}

	// Chained replication is refused.
	third := startSQLiteServer(t, t.TempDir())
	third.client.Do(ctx, "REPLICAOF", "127.0.0.1", strings.Split(replica.addr, ":")[1])
	time.Sleep(300 * time.Millisecond)
	if got := info(t, third.client, "master_link_status"); got == "up" {
		t.Fatal("a replica must not serve replicas")
	}
	third.client.Do(ctx, "REPLICAOF", "NO", "ONE")

	// Manual failover: promote the replica, which then accepts writes.
	if err := r.Do(ctx, "REPLICAOF", "NO", "ONE").Err(); err != nil {
		t.Fatal(err)
	}
	if err := r.Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatalf("promoted replica refused a write: %v", err)
	}
	if got := info(t, r, "role"); got != "master" {
		t.Fatalf("role after promotion: %s", got)
	}
}

// A replica that loses its primary reconnects and resyncs everything,
// including writes made while it was away.
func TestReplicaResyncsAfterPrimaryRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	primary := startSQLiteServer(t, dir)
	addr := primary.addr
	primary.client.Set(ctx, "a", "1", 0)

	replica := startSQLiteServer(t, t.TempDir())
	replica.srv.StartReplica(addr)
	waitFor(t, "first sync", func() bool { return replica.client.Get(ctx, "a").Val() == "1" })

	// Restart the primary on the same port with the same data, and change
	// things while the replica is disconnected.
	primary.stop()
	st, err := store.OpenSharded(dir, 4, store.Options{Compress: true, CleanupInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	st.Delete("a")
	st.Set("b", []byte("2"), store.SetOptions{})
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("could not reuse port %s: %v", addr, err)
	}
	srv := New(st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	go srv.Serve(ln)
	defer func() { srv.Close(); st.Close() }()

	waitFor(t, "resync", func() bool {
		return replica.client.Get(ctx, "b").Val() == "2" && replica.client.Exists(ctx, "a").Val() == 0
	})
	if got := info(t, replica.client, "repl_full_syncs"); got != "2" {
		t.Fatalf("repl_full_syncs:%s, want 2", got)
	}
}
