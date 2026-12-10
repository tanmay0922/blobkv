package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

// MaxShards is a sanity limit; each shard is a database file with its own
// connections.
const MaxShards = 256

// Sharded is a Store that spreads keys over several SQLite files ("shards").
//
// Each shard has its own writer, so with 16 shards up to 16 writes can run at
// the same time instead of queueing behind one. Every key always maps to the
// same shard (see ShardOf), so a GET finds the value where the SET put it.
//
//	SET user:1 ─▶ ShardOf("user:1", 16) = 5 ─▶ shard-005.db
//	SET user:2 ─▶ ShardOf("user:2", 16) = 12 ─▶ shard-012.db
type Sharded struct {
	shards []*SQLite
}

// layout is saved as meta.json in the data directory. It records how many
// shards the data was written with, so a restart with a different -shards
// value is refused instead of silently looking for keys in the wrong files.
type layout struct {
	Version int `json:"version"`
	Shards  int `json:"shards"`
}

const layoutVersion = 1

// OpenSharded opens (or creates) n shard files in dir. opts.Readers is
// ignored: reader connections are shared out between the shards.
func OpenSharded(dir string, n int, opts Options) (*Sharded, error) {
	if n < 1 || n > MaxShards {
		return nil, fmt.Errorf("shard count must be between 1 and %d, got %d", MaxShards, n)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}
	if err := checkLayout(dir, n); err != nil {
		return nil, err
	}

	// Share reader connections out between shards, so 16 shards don't open
	// 16 × NumCPU connections. Every shard keeps at least 2.
	opts.Readers = min(runtime.NumCPU(), max(2, 2*runtime.NumCPU()/n))

	s := &Sharded{shards: make([]*SQLite, 0, n)}
	for i := 0; i < n; i++ {
		shard, err := OpenSQLite(shardPath(dir, i), opts)
		if err != nil {
			s.Close()
			return nil, fmt.Errorf("open shard %d: %w", i, err)
		}
		s.shards = append(s.shards, shard)
	}
	return s, nil
}

func shardPath(dir string, i int) string {
	return filepath.Join(dir, fmt.Sprintf("shard-%03d.db", i))
}

func checkLayout(dir string, n int) error {
	metaPath := filepath.Join(dir, "meta.json")

	raw, err := os.ReadFile(metaPath)
	if err == nil {
		var l layout
		if err := json.Unmarshal(raw, &l); err != nil {
			return fmt.Errorf("read %s: %w", metaPath, err)
		}
		if l.Version != layoutVersion {
			return fmt.Errorf("%s has layout version %d; this blobkv understands version %d", metaPath, l.Version, layoutVersion)
		}
		if l.Shards != n {
			return fmt.Errorf("data in %s was written with %d shards, but blobkv was started with %d; "+
				"keys would be looked up in the wrong files. Start with -shards=%d", dir, l.Shards, n, l.Shards)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	// No meta.json: this must be a fresh directory. Refuse to adopt one that
	// already holds database files, so existing data is never misread.
	existing, _ := filepath.Glob(filepath.Join(dir, "*.db"))
	if len(existing) > 0 {
		return fmt.Errorf("%s already contains database files (%s) but no meta.json; "+
			"use an empty -data directory", dir, filepath.Base(existing[0]))
	}

	raw, _ = json.MarshalIndent(layout{Version: layoutVersion, Shards: n}, "", "  ")
	tmp := metaPath + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, metaPath) // rename is atomic: never a half-written meta.json
}

func (s *Sharded) shardFor(key string) *SQLite {
	return s.shards[ShardOf(key, len(s.shards))]
}

func (s *Sharded) Get(key string) ([]byte, bool, error) {
	return s.shardFor(key).Get(key)
}

func (s *Sharded) Set(key string, value []byte, opts SetOptions) error {
	return s.shardFor(key).Set(key, value, opts)
}

func (s *Sharded) Expire(key string, at int64) (bool, error) {
	return s.shardFor(key).Expire(key, at)
}

func (s *Sharded) Persist(key string) (bool, error) {
	return s.shardFor(key).Persist(key)
}

func (s *Sharded) ExpiresAt(key string) (int64, bool, error) {
	return s.shardFor(key).ExpiresAt(key)
}

// RemoveExpired runs expiry cleanup on every shard now.
func (s *Sharded) RemoveExpired() (int, error) {
	total := 0
	for _, shard := range s.shards {
		n, err := shard.RemoveExpired()
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// Delete groups keys by shard and deletes each group in that shard's own
// transaction. Note: a multi-key DEL is atomic per shard, not across shards
// (Redis Cluster has the same rule for keys in different slots).
func (s *Sharded) Delete(keys ...string) (int, error) {
	total := 0
	for i, group := range s.groupByShard(keys) {
		n, err := s.shards[i].Delete(group...)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (s *Sharded) Exists(keys ...string) (int, error) {
	total := 0
	for i, group := range s.groupByShard(keys) {
		n, err := s.shards[i].Exists(group...)
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (s *Sharded) groupByShard(keys []string) map[int][]string {
	groups := make(map[int][]string)
	for _, k := range keys {
		i := ShardOf(k, len(s.shards))
		groups[i] = append(groups[i], k)
	}
	return groups
}

// Stats adds up the counters of all shards.
func (s *Sharded) Stats() Stats {
	var total Stats
	var commits, checkpoints, waits []time.Duration
	for _, shard := range s.shards {
		total = total.add(shard.Stats())
		commits = append(commits, shard.commitTimes.snapshot()...)
		checkpoints = append(checkpoints, shard.checkpointTimes.snapshot()...)
		waits = append(waits, shard.queueWaits.snapshot()...)
	}
	total.Commit = percentiles(commits)
	total.Checkpoint = percentiles(checkpoints)
	total.QueueWait = percentiles(waits)
	return total
}

// NumShards reports how many shards the store has.
func (s *Sharded) NumShards() int { return len(s.shards) }

func (s *Sharded) Close() error {
	var errs []error
	for _, shard := range s.shards {
		errs = append(errs, shard.Close())
	}
	return errors.Join(errs...)
}
