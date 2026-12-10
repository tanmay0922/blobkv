// Package store defines where blobkv keeps its data.
//
// The server only talks to the Store interface, never to a concrete type.
// Step 1 uses an in-memory map; step 2 adds a SQLite-backed store that
// satisfies the same interface, so the server code will not need to change.
package store

import "sync"

// Store is a key-value store for blobs (arbitrary bytes).
type Store interface {
	// Get returns the value for key, and false if the key does not exist.
	Get(key string) ([]byte, bool, error)

	// Set stores value under key, replacing any existing value.
	Set(key string, value []byte) error

	// Delete removes the given keys and returns how many existed.
	Delete(keys ...string) (int, error)

	// Exists returns how many of the given keys exist. A key named twice is
	// counted twice, matching Redis.
	Exists(keys ...string) (int, error)

	// Close releases any resources the store holds.
	Close() error
}

// Stats are counters a store keeps since it was opened.
type Stats struct {
	WriteOps     int64 // writes committed (SET and DEL)
	WriteBatches int64 // transactions used for them: WriteOps/WriteBatches is the avg batch size
	BytesIn      int64 // value bytes received by SET
	BytesStored  int64 // value bytes written after compression
}

func (a Stats) add(b Stats) Stats {
	return Stats{a.WriteOps + b.WriteOps, a.WriteBatches + b.WriteBatches, a.BytesIn + b.BytesIn, a.BytesStored + b.BytesStored}
}

// Statser is implemented by stores that keep Stats.
type Statser interface {
	Stats() Stats
}

// Memory is a Store that keeps everything in a Go map. Data is lost when the
// server stops. It is safe for use by many connections at once.
type Memory struct {
	// RWMutex lets many readers in at once but only one writer, and no
	// readers while a write is in progress. SQLite works the same way,
	// which is the bottleneck step 3 (sharding) will work around.
	mu   sync.RWMutex
	data map[string][]byte
}

func NewMemory() *Memory {
	return &Memory{data: make(map[string][]byte)}
}

func (m *Memory) Get(key string) ([]byte, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[key]
	return v, ok, nil
}

func (m *Memory) Set(key string, value []byte) error {
	// Keep our own copy so the caller can reuse its buffer afterwards.
	v := make([]byte, len(value))
	copy(v, value)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = v
	return nil
}

func (m *Memory) Delete(keys ...string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, k := range keys {
		if _, ok := m.data[k]; ok {
			delete(m.data, k)
			n++
		}
	}
	return n, nil
}

func (m *Memory) Exists(keys ...string) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := 0
	for _, k := range keys {
		if _, ok := m.data[k]; ok {
			n++
		}
	}
	return n, nil
}

func (m *Memory) Close() error { return nil }
