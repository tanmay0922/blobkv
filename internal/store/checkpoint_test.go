package store

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCheckpointModes(t *testing.T) {
	for _, mode := range []CheckpointMode{"", CheckpointInline, CheckpointBackground, CheckpointOff} {
		t.Run(string(mode)+"-mode", func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ckpt.db")
			s, err := OpenSQLite(path, Options{Checkpoint: mode, CleanupInterval: -1})
			if err != nil {
				t.Fatal(err)
			}
			val := make([]byte, 8<<10)
			for i := 0; i < 1000; i++ { // ~8 MB: past the 4 MB auto-checkpoint point
				if err := s.Set(fmt.Sprint(i), val, SetOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if mode == CheckpointBackground {
				deadline := time.Now().Add(3 * time.Second)
				for s.Stats().Checkpoints == 0 {
					if time.Now().After(deadline) {
						t.Fatal("background checkpointer never ran")
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			// Closing the last connection checkpoints and removes the WAL.
			if _, err := os.Stat(path + "-wal"); !os.IsNotExist(err) {
				t.Fatalf("WAL file still present after Close (err %v)", err)
			}
			s, err = OpenSQLite(path, Options{Checkpoint: mode, CleanupInterval: -1})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if n, _ := s.Exists("0", "999"); n != 2 {
				t.Fatalf("data missing after reopen: %d of 2 keys", n)
			}
		})
	}
}

func TestBadCheckpointMode(t *testing.T) {
	if _, err := OpenSQLite(filepath.Join(t.TempDir(), "x.db"), Options{Checkpoint: "sometimes"}); err == nil {
		t.Fatal("expected an error for an unknown checkpoint mode")
	}
}

func TestPercentiles(t *testing.T) {
	var r latencyRing
	for i := 1; i <= 100; i++ {
		r.add(time.Duration(i) * time.Millisecond)
	}
	p := percentiles(r.snapshot())
	if p.P50 != 51*time.Millisecond || p.P99 != 100*time.Millisecond || p.Max != 100*time.Millisecond {
		t.Fatalf("got %+v", p)
	}
	for i := 0; i < 10000; i++ { // wraps around: only recent samples remain
		r.add(time.Microsecond)
	}
	if p := percentiles(r.snapshot()); p.Max != time.Microsecond {
		t.Fatalf("old samples not overwritten: %+v", p)
	}
}
