package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Replication, store side.
//
// A replica needs (1) a copy of everything, then (2) every write after that
// copy, with no write missed and none applied twice. The hard part is the
// boundary between the two. Each shard solves it inside its writer
// goroutine, which is the only place writes happen, in order:
//
//	writer: … batch 41 commits │ opSubscribe │ batch 42 commits …
//	                           ▼
//	         open a read transaction here (SQLite pins it to this exact state)
//	         and start forwarding every later batch to the subscriber
//
// The snapshot is then read from that transaction at leisure, without
// blocking writes: in WAL mode a read transaction keeps seeing the state it
// started with while new commits go on. Batch 42 onwards arrives through the
// subscriber's channel. That is a "consistent cut".
//
// Values travel exactly as stored (usually zstd-compressed), so replicas
// receive ~5× fewer bytes and skip compression entirely.

// ReplKind is the kind of a replicated write.
type ReplKind uint8

const (
	ReplSet      ReplKind = iota + 1 // set Keys[0] to Value
	ReplDel                          // delete Keys
	ReplExpireAt                     // set Keys[0] to expire at ExpiresAt (in the past: delete)
	ReplPersist                      // remove Keys[0]'s expiry
)

// ReplOp is one committed write, as sent to replicas. Expiry times are
// absolute, so applying the same op later gives the same result.
type ReplOp struct {
	Kind      ReplKind
	Keys      []string
	Value     []byte // as stored: possibly compressed (see Enc)
	Enc       int    // 0 = raw, 1 = zstd
	Size      int    // uncompressed length
	ExpiresAt int64  // Unix ms; 0 = never
	KeepTTL   bool
}

// Row is one live key in a snapshot.
type Row struct {
	Key       string
	Value     []byte // as stored
	Enc       int
	Size      int
	ExpiresAt int64 // 0 = never
}

// Replicable is implemented by stores that can act as a replication primary
// or apply a replication stream.
type Replicable interface {
	Store
	// Subscribe takes a consistent snapshot and starts streaming later
	// writes. bufferLimit caps the bytes waiting to be sent; past it the
	// subscription is dropped (the replica must resync) rather than slowing
	// the primary down.
	Subscribe(bufferLimit int64) (*Subscription, error)
	// Apply queues a replicated write without waiting for it. Writes to
	// the same key are applied in the order Apply was called.
	Apply(op ReplOp) error
	// Flush queues deletion of every key (the start of a full resync).
	Flush() error
	// ApplyErrors counts queued writes that failed.
	ApplyErrors() int64
}

// subscriber receives committed writes from one or more shards.
type subscriber struct {
	ch       chan []ReplOp
	buffered atomic.Int64 // value bytes sent to ch but not yet Released
	limit    int64
	dropped  chan struct{}
	once     sync.Once
}

func newSubscriber(limit int64) *subscriber {
	return &subscriber{
		// Room for many batches; the byte limit is the real bound.
		ch:      make(chan []ReplOp, 1<<14),
		limit:   limit,
		dropped: make(chan struct{}),
	}
}

func (sub *subscriber) drop() { sub.once.Do(func() { close(sub.dropped) }) }

func (sub *subscriber) isDropped() bool {
	select {
	case <-sub.dropped:
		return true
	default:
		return false
	}
}

// send hands a batch to the subscriber without ever blocking the writer.
// If the subscriber is too far behind, it is dropped instead.
func (sub *subscriber) send(ops []ReplOp) {
	n := opBytes(ops)
	if sub.buffered.Add(n) > sub.limit {
		sub.drop()
		return
	}
	select {
	case sub.ch <- ops:
	default:
		sub.drop()
	}
}

func opBytes(ops []ReplOp) int64 {
	var n int64
	for _, op := range ops {
		n += int64(len(op.Value)) + 64
	}
	return n
}

// publish forwards a committed batch to the shard's subscribers. Writes
// that changed nothing (DEL of a missing key, EXPIRE of a missing key) and
// expiry cleanup (replicas expire keys themselves) are left out.
func (s *SQLite) publish(batch []*writeOp, errs []error) {
	if len(s.subs) == 0 {
		return
	}
	var ops []ReplOp
	for i, op := range batch {
		if errs[i] != nil {
			continue
		}
		switch op.kind {
		case opSet:
			ops = append(ops, ReplOp{Kind: ReplSet, Keys: op.keys, Value: op.value, Enc: op.enc,
				Size: op.size, ExpiresAt: op.expiresAt, KeepTTL: op.keepTTL})
		case opDel:
			if op.result > 0 {
				ops = append(ops, ReplOp{Kind: ReplDel, Keys: op.keys})
			}
		case opExpire:
			if op.result > 0 {
				ops = append(ops, ReplOp{Kind: ReplExpireAt, Keys: op.keys, ExpiresAt: op.expiresAt})
			}
		case opPersist:
			if op.result > 0 {
				ops = append(ops, ReplOp{Kind: ReplPersist, Keys: op.keys})
			}
		case opFlush:
			// Only replicas flush, and replicas are not re-replicated.
		}
	}

	live := s.subs[:0]
	for _, sub := range s.subs {
		if len(ops) > 0 {
			sub.send(ops)
		}
		if !sub.isDropped() {
			live = append(live, sub)
		}
	}
	clear(s.subs[len(live):])
	s.subs = live
}

// handleSubscribe runs in the writer goroutine, between two batches.
func (s *SQLite) handleSubscribe(op *writeOp) {
	tx, err := s.snapDB.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err == nil {
		// A read transaction picks its snapshot at its first read, so read
		// something now, while no write can happen.
		var n int
		err = tx.QueryRow(`SELECT count(*) FROM sqlite_master`).Scan(&n)
		if err != nil {
			tx.Rollback()
		}
	}
	if err == nil {
		op.snapshot = tx
		s.subs = append(s.subs, op.sub)
	}
	op.done <- err
}

// Subscription is a replica's view of a primary: Snapshot first, then Ops.
type Subscription struct {
	sub   *subscriber
	snaps []*sql.Tx
	once  sync.Once
}

// Snapshot calls fn for every live key, one shard after another, each shard
// as of its consistent cut. Call it once, before reading Ops.
func (u *Subscription) Snapshot(fn func(Row) error) error {
	defer u.closeSnapshots()
	now := NowMillis()
	for _, tx := range u.snaps {
		rows, err := tx.Query(`SELECT key, data, enc, coalesce(raw_size, length(data), 0), coalesce(expires_at, 0)
			FROM blobs WHERE expires_at IS NULL OR expires_at > ?`, now)
		if err != nil {
			return err
		}
		for rows.Next() {
			var r Row
			var key []byte
			if err := rows.Scan(&key, &r.Value, &r.Enc, &r.Size, &r.ExpiresAt); err != nil {
				rows.Close()
				return err
			}
			r.Key = string(key)
			if err := fn(r); err != nil {
				rows.Close()
				return err
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (u *Subscription) closeSnapshots() {
	u.once.Do(func() {
		for _, tx := range u.snaps {
			tx.Rollback()
		}
	})
}

// Ops delivers committed batches, in commit order per shard.
func (u *Subscription) Ops() <-chan []ReplOp { return u.sub.ch }

// Release reports that a batch received from Ops has been sent, freeing
// its bytes from the buffer limit.
func (u *Subscription) Release(ops []ReplOp) { u.sub.buffered.Add(-opBytes(ops)) }

// Dropped is closed when the subscription fell too far behind or was closed.
func (u *Subscription) Dropped() <-chan struct{} { return u.sub.dropped }

// Close ends the subscription. Shard writers forget it at their next commit.
func (u *Subscription) Close() {
	u.closeSnapshots()
	u.sub.drop()
}

// Subscribe registers with every shard, one at a time.
func (s *Sharded) Subscribe(bufferLimit int64) (*Subscription, error) {
	u := &Subscription{sub: newSubscriber(bufferLimit)}
	for _, shard := range s.shards {
		op := &writeOp{kind: opSubscribe, sub: u.sub}
		if err := shard.submit(op); err != nil {
			u.Close()
			return nil, err
		}
		u.snaps = append(u.snaps, op.snapshot)
	}
	return u, nil
}

// Apply queues one replicated write on the key's shard.
func (s *Sharded) Apply(op ReplOp) error {
	if len(op.Keys) == 0 {
		return errors.New("replicated write without a key")
	}
	shard := s.shardFor(op.Keys[0])
	w := &writeOp{keys: op.Keys, async: true}
	switch op.Kind {
	case ReplSet:
		if op.Enc != encRaw && op.Enc != encZstd {
			return fmt.Errorf("unknown value encoding %d", op.Enc)
		}
		w.kind, w.value, w.enc, w.size = opSet, op.Value, op.Enc, op.Size
		w.expiresAt, w.keepTTL = op.ExpiresAt, op.KeepTTL
	case ReplDel:
		w.kind = opDel
	case ReplExpireAt:
		w.kind, w.expiresAt = opExpire, op.ExpiresAt
	case ReplPersist:
		w.kind = opPersist
	default:
		return fmt.Errorf("unknown replicated write kind %d", op.Kind)
	}
	return shard.submit(w)
}

// Flush queues deletion of every key on every shard. Writes queued after
// it land after it, because each shard's queue is in order.
func (s *Sharded) Flush() error {
	for _, shard := range s.shards {
		if err := shard.submit(&writeOp{kind: opFlush, async: true}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Sharded) ApplyErrors() int64 {
	var n int64
	for _, shard := range s.shards {
		n += shard.asyncErrors.Load()
	}
	return n
}
