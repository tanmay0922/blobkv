// Package store defines where blobkv keeps its data.
//
// The server only talks to the Store interface, never to a concrete type.
// Step 1 uses an in-memory map; step 2 adds a SQLite-backed store that
// satisfies the same interface, so the server code will not need to change.
package store

import (
	"sync"
	"time"
)

// Store is a key-value store for blobs (arbitrary bytes).
//
// Keys may have an expiry time. An expired key behaves exactly like a
// missing one from the moment it expires, even if the store has not
// physically removed it yet. Times are Unix milliseconds.
type Store interface {
	// Get returns the value for key, and false if the key does not exist.
	Get(key string) ([]byte, bool, error)

	// Set stores value under key, replacing any existing value.
	Set(key string, value []byte, opts SetOptions) error

	// Delete removes the given keys and returns how many existed.
	Delete(keys ...string) (int, error)

	// Exists returns how many of the given keys exist. A key named twice is
	// counted twice, matching Redis.
	Exists(keys ...string) (int, error)

	// Expire makes key expire at time at. A time that is not in the future
	// deletes the key now. It returns false if the key does not exist.
	Expire(key string, at int64) (bool, error)

	// Persist removes key's expiry. It returns false if the key does not
	// exist or has no expiry.
	Persist(key string) (bool, error)

	// ExpiresAt returns when key expires (0 = never), and false if the key
	// does not exist.
	ExpiresAt(key string) (int64, bool, error)

	// Close releases any resources the store holds.
	Close() error
}

// SetOptions are the options of a Set.
type SetOptions struct {
	// ExpiresAt is when the key expires, in Unix milliseconds; 0 = never.
	// Without KeepTTL, a Set replaces any expiry the key had.
	ExpiresAt int64
	// KeepTTL keeps the key's current expiry, like Redis SET ... KEEPTTL.
	KeepTTL bool
}

// NowMillis is the current time in Unix milliseconds.
func NowMillis() int64 { return time.Now().UnixMilli() }

// Stats are counters a store keeps since it was opened.
type Stats struct {
	WriteOps     int64 // writes committed (SET, DEL, EXPIRE, ...)
	WriteBatches int64 // transactions used for them: WriteOps/WriteBatches is the avg batch size
	BytesIn      int64 // value bytes received by SET
	BytesStored  int64 // value bytes written after compression
	ExpiredKeys  int64 // expired keys removed by background cleanup

	Checkpoints       int64       // WAL checkpoints run in the background
	ForcedCheckpoints int64       // of those, blocking ones because the WAL grew too large
	WALBytes          int64       // current total size of the WAL files
	Commit            Percentiles // how long batch transactions take (recent)
	QueueWait         Percentiles // how long writes wait in the queue before their batch starts
	Checkpoint        Percentiles // how long background checkpoints take (recent)
}

func (a Stats) add(b Stats) Stats {
	return Stats{
		WriteOps:     a.WriteOps + b.WriteOps,
		WriteBatches: a.WriteBatches + b.WriteBatches,
		BytesIn:      a.BytesIn + b.BytesIn,
		BytesStored:  a.BytesStored + b.BytesStored,
		ExpiredKeys:  a.ExpiredKeys + b.ExpiredKeys,

		Checkpoints:       a.Checkpoints + b.Checkpoints,
		ForcedCheckpoints: a.ForcedCheckpoints + b.ForcedCheckpoints,
		WALBytes:          a.WALBytes + b.WALBytes,
		// Percentiles cannot be added; Sharded merges the raw samples.
	}
}

// Statser is implemented by stores that keep Stats.
type Statser interface {
	Stats() Stats
}

// Memory is a Store that keeps everything in a Go map. Data is lost when the
// server stops. It is safe for use by many connections at once.
type Memory struct {
	// RWMutex lets many readers in at once but only one writer, and no
	// readers while a write is in progress.
	mu   sync.RWMutex
	data map[string]entry
}

type entry struct {
	value     []byte
	expiresAt int64 // 0 = never
}

func (e entry) live(now int64) bool { return e.expiresAt == 0 || e.expiresAt > now }

func NewMemory() *Memory {
	return &Memory{data: make(map[string]entry)}
}

// lookup returns key's entry if it exists and has not expired.
func (m *Memory) lookup(key string, now int64) (entry, bool) {
	e, ok := m.data[key]
	if !ok || !e.live(now) {
		return entry{}, false
	}
	return e, true
}

// evictSome removes up to 20 expired entries. It is called on every write,
// so expired keys that are never read again still get cleaned up. Go visits
// map entries in random order, so this is a random sample, the same idea
// Redis uses for its own expiry.
func (m *Memory) evictSome(now int64) {
	checked := 0
	for k, e := range m.data {
		if !e.live(now) {
			delete(m.data, k)
		}
		if checked++; checked == 20 {
			return
		}
	}
}

func (m *Memory) Get(key string) ([]byte, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.lookup(key, NowMillis())
	return e.value, ok, nil
}

func (m *Memory) Set(key string, value []byte, opts SetOptions) error {
	// Keep our own copy so the caller can reuse its buffer afterwards.
	v := make([]byte, len(value))
	copy(v, value)

	m.mu.Lock()
	defer m.mu.Unlock()
	now := NowMillis()
	m.evictSome(now)
	exp := opts.ExpiresAt
	if opts.KeepTTL {
		old, _ := m.lookup(key, now)
		exp = old.expiresAt
	}
	m.data[key] = entry{value: v, expiresAt: exp}
	return nil
}

func (m *Memory) Delete(keys ...string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := NowMillis()
	n := 0
	for _, k := range keys {
		if _, ok := m.lookup(k, now); ok {
			n++
		}
		delete(m.data, k)
	}
	return n, nil
}

func (m *Memory) Exists(keys ...string) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	now := NowMillis()
	n := 0
	for _, k := range keys {
		if _, ok := m.lookup(k, now); ok {
			n++
		}
	}
	return n, nil
}

func (m *Memory) Expire(key string, at int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := NowMillis()
	e, ok := m.lookup(key, now)
	if !ok {
		delete(m.data, key)
		return false, nil
	}
	if at <= now {
		delete(m.data, key)
	} else {
		e.expiresAt = at
		m.data[key] = e
	}
	return true, nil
}

func (m *Memory) Persist(key string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.lookup(key, NowMillis())
	if !ok || e.expiresAt == 0 {
		return false, nil
	}
	e.expiresAt = 0
	m.data[key] = e
	return true, nil
}

func (m *Memory) ExpiresAt(key string) (int64, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.lookup(key, NowMillis())
	return e.expiresAt, ok, nil
}

func (m *Memory) Close() error { return nil }
