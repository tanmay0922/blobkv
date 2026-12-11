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

	"github.com/tanmay0922/blobkv/internal/cluster"
	"github.com/tanmay0922/blobkv/internal/store"
)

type testNode struct {
	addr  string
	store *store.Memory
}

// startCluster runs n nodes on free ports, splitting the slots evenly.
func startCluster(t *testing.T, n int) []testNode {
	t.Helper()
	lns := make([]net.Listener, n)
	var spec []string
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i] = ln
		start := i * cluster.NumSlots / n
		end := (i+1)*cluster.NumSlots/n - 1
		spec = append(spec, fmt.Sprintf("%s=%d-%d", ln.Addr(), start, end))
	}

	nodes := make([]testNode, n)
	for i, ln := range lns {
		cfg, err := cluster.Parse(strings.Join(spec, ","), ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		st := store.NewMemory()
		srv := New(st, slog.New(slog.NewTextHandler(io.Discard, nil))).WithCluster(cfg)
		go srv.Serve(ln)
		t.Cleanup(func() { srv.Close() })
		nodes[i] = testNode{addr: ln.Addr().String(), store: st}
	}
	return nodes
}

func TestClusterRedirects(t *testing.T) {
	nodes := startCluster(t, 3)
	c := dial(t, nodes[0].addr) // owns slots 0-5460

	// "hello" is slot 866: ours. "foo" is slot 12182: node 3's.
	roundTrip(t, c, cmd("SET", "hello", "world"), "+OK\r\n")
	roundTrip(t, c, cmd("GET", "hello"), "$5\r\nworld\r\n")
	roundTrip(t, c, cmd("GET", "foo"), "-MOVED 12182 "+nodes[2].addr+"\r\n")
	roundTrip(t, c, cmd("SET", "foo", "x"), "-MOVED 12182 "+nodes[2].addr+"\r\n")

	// Multi-key commands need every key in one slot.
	roundTrip(t, c, cmd("DEL", "hello", "foo"), "-CROSSSLOT Keys in request don't hash to the same slot\r\n")
	// Hash tags keep related keys together: both hash only "user1000" (slot 3443, ours).
	roundTrip(t, c, cmd("SET", "{user1000}.a", "1"), "+OK\r\n")
	roundTrip(t, c, cmd("SET", "{user1000}.b", "2"), "+OK\r\n")
	roundTrip(t, c, cmd("EXISTS", "{user1000}.a", "{user1000}.b"), ":2\r\n")
	roundTrip(t, c, cmd("DEL", "{user1000}.a", "{user1000}.b"), ":2\r\n")

	// Commands without keys work on any node.
	roundTrip(t, c, cmd("PING"), "+PONG\r\n")
	roundTrip(t, c, cmd("CLUSTER", "KEYSLOT", "foo"), ":12182\r\n")
	roundTrip(t, c, cmd("READONLY"), "+OK\r\n")

	// The redirect target really holds the key.
	c3 := dial(t, nodes[2].addr)
	roundTrip(t, c3, cmd("SET", "foo", "bar"), "+OK\r\n")
	roundTrip(t, c3, cmd("GET", "foo"), "$3\r\nbar\r\n")
}

func TestClusterSlotsReply(t *testing.T) {
	nodes := startCluster(t, 2)
	c := dial(t, nodes[1].addr)
	host, port, _ := net.SplitHostPort(nodes[0].addr)
	id := mustNodeID(t, nodes[0].addr)
	// First entry: [0, 8191, [host, port, id]], then the second node's.
	want := fmt.Sprintf("*2\r\n*3\r\n:0\r\n:8191\r\n*3\r\n$%d\r\n%s\r\n:%s\r\n$40\r\n%s\r\n", len(host), host, port, id)
	io.WriteString(c, cmd("CLUSTER", "SLOTS"))
	got := make([]byte, len(want))
	if _, err := io.ReadFull(c, got); err != nil || string(got) != want {
		t.Fatalf("CLUSTER SLOTS:\n got %q\nwant %q (err %v)", got, want, err)
	}
}

func mustNodeID(t *testing.T, addr string) string {
	cfg, err := cluster.Parse(addr+"=0-16383", addr)
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Me().ID
}

func TestClusterCommandWithoutClusterMode(t *testing.T) {
	c := dial(t, startServer(t))
	roundTrip(t, c, cmd("CLUSTER", "SLOTS"), "-ERR This instance has cluster support disabled\r\n")
	roundTrip(t, c, cmd("CLUSTER", "KEYSLOT", "somekey"), ":11058\r\n")
	// Without cluster mode every key is served locally.
	roundTrip(t, c, cmd("SET", "foo", "1"), "+OK\r\n")
}

// The real test: go-redis's cluster client discovers the slot map and
// routes every command to the right node, with no blobkv-specific code.
func TestGoRedisClusterClient(t *testing.T) {
	nodes := startCluster(t, 3)
	ctx := context.Background()
	rdb := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    []string{nodes[0].addr}, // one seed is enough
		Protocol: 2,
	})
	defer rdb.Close()

	const n = 600
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("layout:user:%d", i)
		if err := rdb.Set(ctx, k, fmt.Sprint(i), time.Hour).Err(); err != nil {
			t.Fatalf("SET %s: %v", k, err)
		}
	}
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("layout:user:%d", i)
		v, err := rdb.Get(ctx, k).Result()
		if err != nil || v != fmt.Sprint(i) {
			t.Fatalf("GET %s = %q, %v", k, v, err)
		}
		if ttl := rdb.TTL(ctx, k).Val(); ttl <= 0 || ttl > time.Hour {
			t.Fatalf("TTL %s = %v", k, ttl)
		}
	}

	// Every key is stored on exactly the node that owns its slot, and the
	// keys are spread across all three nodes.
	cfgs := make([]*cluster.Config, len(nodes))
	var spec []string
	for i, nd := range nodes {
		start, end := i*cluster.NumSlots/3, (i+1)*cluster.NumSlots/3-1
		spec = append(spec, fmt.Sprintf("%s=%d-%d", nd.addr, start, end))
	}
	for i, nd := range nodes {
		cfgs[i], _ = cluster.Parse(strings.Join(spec, ","), nd.addr)
	}
	perNode := make([]int, len(nodes))
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("layout:user:%d", i)
		for j, nd := range nodes {
			has, _ := nd.store.Exists(k)
			owns := cfgs[j].Owns(cluster.Slot(k))
			if (has == 1) != owns {
				t.Fatalf("key %q: on node %d = %v, but node owns its slot = %v", k, j, has == 1, owns)
			}
			perNode[j] += has
		}
	}
	for j, c := range perNode {
		if c < n/6 {
			t.Errorf("node %d holds only %d of %d keys", j, c, n)
		}
	}
	t.Logf("keys per node: %v", perNode)
}
