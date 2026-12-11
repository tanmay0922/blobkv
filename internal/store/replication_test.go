package store

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/tanmay0922/blobkv/internal/payload"
)

// barrier waits until every write queued so far on every shard has been
// applied, by sending a synchronous no-op through each shard's queue.
func barrier(t *testing.T, s *Sharded) {
	t.Helper()
	for _, shard := range s.shards {
		if err := shard.submit(&writeOp{kind: opDel}); err != nil {
			t.Fatal(err)
		}
	}
}

func openSharded(t *testing.T, compress bool) *Sharded {
	t.Helper()
	s, err := OpenSharded(t.TempDir(), 4, Options{Compress: compress, CleanupInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// replicate copies primary into replica the way a replica server does:
// flush, apply the snapshot, then apply streamed ops.
func startReplicating(t *testing.T, primary, replica *Sharded) (*Subscription, func()) {
	t.Helper()
	sub, err := primary.Subscribe(1 << 30)
	if err != nil {
		t.Fatal(err)
	}
	replica.Flush()
	err = sub.Snapshot(func(r Row) error {
		return replica.Apply(ReplOp{Kind: ReplSet, Keys: []string{r.Key}, Value: r.Value, Enc: r.Enc, Size: r.Size, ExpiresAt: r.ExpiresAt})
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case ops := <-sub.Ops():
				for _, op := range ops {
					if err := replica.Apply(op); err != nil {
						t.Error(err)
					}
				}
				sub.Release(ops)
			case <-stop:
				// Drain what is already queued, then stop.
				for {
					select {
					case ops := <-sub.Ops():
						for _, op := range ops {
							replica.Apply(op)
						}
						sub.Release(ops)
					default:
						return
					}
				}
			}
		}
	}()
	return sub, func() { close(stop); <-done }
}

func assertSameData(t *testing.T, primary, replica *Sharded, keys []string) {
	t.Helper()
	barrier(t, replica)
	diffs := 0
	for _, k := range keys {
		pv, pok, _ := primary.Get(k)
		rv, rok, _ := replica.Get(k)
		pe, _, _ := primary.ExpiresAt(k)
		re, _, _ := replica.ExpiresAt(k)
		if pok != rok || !bytes.Equal(pv, rv) || pe != re {
			if diffs++; diffs <= 5 {
				t.Errorf("key %q: primary (%v, %d bytes, exp %d) vs replica (%v, %d bytes, exp %d)",
					k, pok, len(pv), pe, rok, len(rv), re)
			}
		}
	}
	if diffs > 0 {
		t.Fatalf("%d of %d keys differ", diffs, len(keys))
	}
	if n := replica.ApplyErrors(); n != 0 {
		t.Fatalf("%d replicated writes failed", n)
	}
}

// Writers keep changing a small keyspace while a replica subscribes in the
// middle. Every write must reach the replica exactly once: the final
// states must match key for key, including values and expiry times.
func TestReplicationConsistentCut(t *testing.T) {
	primary, replica := openSharded(t, true), openSharded(t, false)

	keys := make([]string, 300)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%d", i)
	}
	values := make([][]byte, 8)
	for i := range values {
		values[i] = payload.Layout(uint64(i), 1000+i*3000) // some compress, some don't
	}

	var wg sync.WaitGroup
	stopWriters := make(chan struct{})
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 1))
			for {
				select {
				case <-stopWriters:
					return
				default:
				}
				k := keys[r.IntN(len(keys))]
				hour := NowMillis() + 3_600_000 + r.Int64N(1000)
				switch r.IntN(10) {
				case 0, 1, 2, 3:
					primary.Set(k, values[r.IntN(len(values))], SetOptions{})
				case 4:
					primary.Set(k, values[r.IntN(len(values))], SetOptions{ExpiresAt: hour})
				case 5:
					primary.Set(k, values[r.IntN(len(values))], SetOptions{KeepTTL: true})
				case 6:
					primary.Delete(k, keys[r.IntN(len(keys))])
				case 7:
					primary.Expire(k, hour)
				case 8:
					primary.Persist(k)
				case 9:
					if r.IntN(20) == 0 {
						primary.Expire(k, NowMillis()-1) // deletes
					}
				}
			}
		}()
	}

	time.Sleep(150 * time.Millisecond) // primary already has data and is busy
	_, stopRepl := startReplicating(t, primary, replica)
	time.Sleep(300 * time.Millisecond) // writes keep flowing during and after the snapshot
	close(stopWriters)
	wg.Wait()
	stopRepl()

	assertSameData(t, primary, replica, keys)
	st := primary.Stats()
	t.Logf("primary committed %d writes; replica matches on all %d keys", st.WriteOps, len(keys))
}

func TestReplicationFlushReplacesOldData(t *testing.T) {
	primary, replica := openSharded(t, true), openSharded(t, true)
	replica.Set("stale", []byte("from an older sync"), SetOptions{})
	primary.Set("fresh", []byte("v"), SetOptions{})

	_, stop := startReplicating(t, primary, replica)
	stop()
	barrier(t, replica)
	if n, _ := replica.Exists("stale"); n != 0 {
		t.Fatal("a full sync must remove keys the primary doesn't have")
	}
	assertSameData(t, primary, replica, []string{"fresh", "stale"})
}

// A subscriber that falls too far behind is dropped instead of slowing the
// primary: the primary's writes never wait for replicas.
func TestSlowSubscriberIsDropped(t *testing.T) {
	primary := openSharded(t, false)
	sub, err := primary.Subscribe(64 << 10) // tiny buffer: 64 KiB
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	sub.Snapshot(func(Row) error { return nil })

	val := make([]byte, 8<<10)
	start := time.Now()
	for i := 0; i < 100; i++ { // ~800 KiB, never read by the subscriber
		if err := primary.Set(fmt.Sprint(i), val, SetOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-sub.Dropped():
	case <-time.After(time.Second):
		t.Fatal("subscriber was not dropped")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("primary writes were slowed down by the subscriber (%v)", d)
	}
	// The shard writers forget the dropped subscriber.
	primary.Set("after", val, SetOptions{})
	for _, shard := range primary.shards {
		barrier(t, primary)
		if len(shard.subs) != 0 {
			// subs is only touched by the writer; reading it after a
			// barrier is safe in practice for this check.
			t.Fatalf("shard still has %d subscribers", len(shard.subs))
		}
	}
}

func TestApplyRejectsBadOps(t *testing.T) {
	s := openSharded(t, false)
	for _, op := range []ReplOp{
		{Kind: ReplSet},
		{Kind: 99, Keys: []string{"k"}},
		{Kind: ReplSet, Keys: []string{"k"}, Enc: 7},
	} {
		if err := s.Apply(op); err == nil {
			t.Errorf("Apply(%+v): expected an error", op)
		}
	}
}
