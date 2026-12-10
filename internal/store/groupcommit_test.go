package store

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

func openTestSQLite(t *testing.T, path string) *SQLite {
	t.Helper()
	s, err := OpenSQLite(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Many concurrent writers should share transactions.
func TestGroupCommitBatchesConcurrentWrites(t *testing.T) {
	s := openTestSQLite(t, filepath.Join(t.TempDir(), "gc.db"))
	defer s.Close()

	const writers, perWriter = 100, 20
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				k := fmt.Sprintf("w%d-%d", w, i)
				if err := s.Set(k, []byte(k), SetOptions{}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	st := s.Stats()
	batches, ops := st.WriteBatches, st.WriteOps
	if ops != writers*perWriter {
		t.Fatalf("ops = %d, want %d", ops, writers*perWriter)
	}
	if batches >= ops {
		t.Fatalf("no batching happened: %d writes in %d transactions", ops, batches)
	}
	t.Logf("%d writes committed in %d transactions (avg %.1f per batch)", ops, batches, float64(ops)/float64(batches))

	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			k := fmt.Sprintf("w%d-%d", w, i)
			v, ok, err := s.Get(k)
			if err != nil || !ok || string(v) != k {
				t.Fatalf("Get(%q) = %q, %v, %v", k, v, ok, err)
			}
		}
	}
}

// Writes from one caller are applied in the order they were made.
func TestGroupCommitKeepsOrder(t *testing.T) {
	s := openTestSQLite(t, filepath.Join(t.TempDir(), "order.db"))
	defer s.Close()

	for i := 0; i < 100; i++ {
		if err := s.Set("k", []byte(fmt.Sprint(i)), SetOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.Delete("k"); err != nil || n != 1 {
		t.Fatalf("Delete = %d, %v", n, err)
	}
	if err := s.Set("k", []byte("last"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	v, _, _ := s.Get("k")
	if string(v) != "last" {
		t.Fatalf("got %q, want %q", v, "last")
	}
}

// Every write that returned success must survive Close and reopen.
func TestCloseKeepsAcknowledgedWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "close.db")
	s := openTestSQLite(t, path)

	var mu sync.Mutex
	var acked []string
	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				k := fmt.Sprintf("w%d-%d", w, i)
				err := s.Set(k, []byte("v"), SetOptions{})
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				acked = append(acked, k)
				mu.Unlock()
			}
		}()
	}

	// Let writes flow, then close while writers are still busy.
	for {
		mu.Lock()
		n := len(acked)
		mu.Unlock()
		if n >= 500 {
			break
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	s = openTestSQLite(t, path)
	defer s.Close()
	n, err := s.Exists(acked...)
	if err != nil || n != len(acked) {
		t.Fatalf("after reopen: %d of %d acknowledged writes found (err %v)", n, len(acked), err)
	}
}

func TestWritesAfterCloseFail(t *testing.T) {
	s := openTestSQLite(t, filepath.Join(t.TempDir(), "closed.db"))
	s.Close()
	if err := s.Set("k", []byte("v"), SetOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Set after Close: got %v, want ErrClosed", err)
	}
	if _, err := s.Delete("k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after Close: got %v, want ErrClosed", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func BenchmarkSQLiteSetParallel(b *testing.B) {
	s, err := OpenSQLite(filepath.Join(b.TempDir(), "bench.db"), Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	val := make([]byte, 1024)
	var n sync.Mutex
	i := 0
	b.SetParallelism(8)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n.Lock()
			i++
			k := fmt.Sprint(i)
			n.Unlock()
			if err := s.Set(k, val, SetOptions{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
