package store

import (
	"database/sql"
	"fmt"
	"os"
	"time"
)

// CheckpointMode chooses who copies the WAL back into the main database
// file ("checkpointing"), and when.
//
// In WAL mode every commit appends pages to the *.db-wal file. Readers
// combine the main file with the WAL, so the WAL must be copied back into
// the main file now and then, or it grows forever and reads get slower.
type CheckpointMode string

const (
	// CheckpointInline is SQLite's default and blobkv's: when the WAL
	// passes ~4 MB (1000 pages), the commit that crossed the line runs the
	// checkpoint before returning. That commit, and every write waiting
	// behind it in the shard's queue, pays for copying the WAL, but the
	// WAL stays small.
	CheckpointInline CheckpointMode = "inline"

	// CheckpointBackground (experimental) turns automatic checkpoints off
	// for the writer and runs them from a separate connection on a timer.
	// In WAL mode a "passive" checkpoint can run while the writer keeps
	// committing, so writes never wait for it. The catch, measured: the
	// WAL can only restart from the beginning once it has been copied
	// completely, which rarely happens under constant writes, so the WAL
	// grows until walSoftLimit forces a blocking checkpoint. In the step 7
	// benchmark it cut the worst commit time (34 → 21 ms) but not client
	// p99, while the WAL grew to ~70 MB per shard instead of ~4 MB.
	CheckpointBackground CheckpointMode = "background"

	// CheckpointOff never checkpoints while running. Only for experiments:
	// the WAL grows without limit until the store is closed.
	CheckpointOff CheckpointMode = "off"
)

const (
	checkpointInterval = 100 * time.Millisecond

	// If the WAL still grows past this size (the checkpointer can fall
	// behind under very heavy writes), a blocking checkpoint brings it back
	// down. This bounds disk use and read cost at the price of a rare pause.
	walSoftLimit = 64 << 20 // 64 MiB
)

func parseCheckpointMode(m CheckpointMode) (CheckpointMode, error) {
	switch m {
	case "":
		return CheckpointInline, nil
	case CheckpointInline, CheckpointBackground, CheckpointOff:
		return m, nil
	}
	return "", fmt.Errorf("unknown checkpoint mode %q (want inline, background or off)", m)
}

// runCheckpointer copies the WAL into the main file every 100ms from its own
// connection, so the writer never stops to do it.
func (s *SQLite) runCheckpointer(db *sql.DB) {
	defer close(s.checkpointEnd)
	t := time.NewTicker(checkpointInterval)
	defer t.Stop()
	for {
		select {
		case <-s.stopCheckpoint:
			return
		case <-t.C:
		}

		mode := "PASSIVE" // copy what it can without waiting for anyone
		if s.walSize() > walSoftLimit {
			// RESTART waits for the writer to pause, copies everything and
			// makes the next commit start the WAL from the beginning.
			mode = "RESTART"
			s.forcedCheckpoints.Add(1)
		}
		var busy, logFrames, done int
		start := time.Now()
		if err := db.QueryRow(`PRAGMA wal_checkpoint(`+mode+`)`).Scan(&busy, &logFrames, &done); err == nil && done > 0 {
			s.checkpoints.Add(1)
			s.checkpointTimes.add(time.Since(start))
		}
	}
}

// walSize is the current size of the WAL file in bytes.
func (s *SQLite) walSize() int64 {
	fi, err := os.Stat(s.path + "-wal")
	if err != nil {
		return 0
	}
	return fi.Size()
}
