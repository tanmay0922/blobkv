package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver: no C compiler (CGo) needed
)

// ErrClosed is returned by operations on a store that has been closed.
var ErrClosed = errors.New("store is closed")

// SQLite is a Store that keeps blobs in a single SQLite database file, so
// data survives restarts.
//
// SQLite allows many readers at once but only one writer at a time, so:
//
//   - Reads go straight to a pool of read-only connections, which in WAL
//     mode can all read at the same time, even while a write is happening.
//
//   - Writes go into a queue. One writer goroutine owns the only write
//     connection and saves queued writes in batches: a single transaction
//     for many writes, so the fixed cost of a commit is paid once per batch
//     instead of once per write. This is called "group commit".
//
//     callers ─▶ [ queue: SET SET DEL SET … ] ─▶ writer goroutine
//     BEGIN; SET; SET; DEL; SET; COMMIT
//     ─▶ wake every caller in the batch
//
// Batches form on their own: while one batch is being committed, new writes
// pile up in the queue, and the next batch takes all of them. A write that
// arrives when the writer is idle is committed immediately, so batching adds
// no delay when the server is quiet and helps most when it is busy.
//
// Expired keys are hidden from reads immediately (every query checks
// expires_at) and removed later by a background cleanup, which also goes
// through the writer queue in small chunks so it never blocks normal writes
// for long.
type SQLite struct {
	path     string
	compress bool
	writer   *sql.DB
	readers  *sql.DB

	stmts writeStmts

	queue     chan *writeOp
	closeOnce sync.Once
	closeErr  error
	closeMu   sync.RWMutex // guards closed and sending on queue
	closed    bool
	writerEnd chan struct{} // closed when the writer goroutine exits

	cleanupChunk int
	stopCleanup  chan struct{}
	cleanupEnd   chan struct{} // closed when the cleanup goroutine exits

	checkpointMode    CheckpointMode
	checkpointDB      *sql.DB // background checkpointer's own connection
	stopCheckpoint    chan struct{}
	checkpointEnd     chan struct{} // closed when the checkpointer exits
	checkpoints       atomic.Int64
	forcedCheckpoints atomic.Int64

	commitTimes     latencyRing // how long each batch transaction took
	queueWaits      latencyRing // how long writes waited before their batch started
	checkpointTimes latencyRing

	batches     atomic.Int64
	writeOps    atomic.Int64
	bytesIn     atomic.Int64 // value bytes received by SET
	bytesStored atomic.Int64 // value bytes written to disk after compression
	expired     atomic.Int64 // keys removed by cleanup
	asyncErrors atomic.Int64 // failed writes nobody was waiting for (replica apply)

	subs   []*subscriber // replication subscribers; only the writer goroutine touches this
	snapDB *sql.DB       // connections for replication snapshots
}

// Options configures a SQLite store.
type Options struct {
	// Readers is the number of parallel read connections (0 = one per core).
	Readers int
	// Compress stores values compressed with zstd when that saves space.
	Compress bool
	// CleanupInterval is how often expired keys are removed from disk.
	// 0 means the default (1s); a negative value disables cleanup.
	CleanupInterval time.Duration
	// CleanupChunk is how many expired rows one cleanup step deletes
	// (0 = default, 1000).
	CleanupChunk int
	// Checkpoint chooses how the WAL is copied back into the database file
	// (default CheckpointInline). See CheckpointMode.
	Checkpoint CheckpointMode
}

const (
	defaultCleanupInterval = time.Second
	defaultCleanupChunk    = 1000
)

type opKind uint8

const (
	opSet       opKind = iota // SET key value [expiry]
	opDel                     // DEL key [key ...]
	opExpire                  // EXPIRE key at
	opPersist                 // PERSIST key
	opCleanup                 // remove up to limit expired rows
	opFlush                   // delete every row (a replica starting a full resync)
	opSubscribe               // register a replication subscriber (see replication.go)
)

// writeOp is one write waiting in the queue.
type writeOp struct {
	kind opKind
	keys []string // one key, or several for a DEL

	value     []byte // opSet: as stored, possibly compressed
	enc       int    // opSet: encRaw or encZstd
	size      int    // opSet: original (uncompressed) length
	expiresAt int64  // opSet, opExpire: Unix ms, 0 = never
	keepTTL   bool   // opSet
	limit     int    // opCleanup
	async     bool   // nobody waits for the result (replica applying a stream)
	sub       *subscriber
	snapshot  *sql.Tx // opSubscribe result: read transaction pinned at the cut

	queued time.Time  // when it entered the queue
	result int        // DEL: live keys deleted; EXPIRE/PERSIST: 1 if changed; cleanup: rows removed
	done   chan error // receives the outcome once the batch commits
}

const (
	// queueSize bounds how many writes can wait. When it is full, callers
	// block ("backpressure") instead of the server using unlimited memory.
	queueSize = 1024

	// A batch closes when it reaches either limit. The byte limit keeps a
	// burst of multi-MB blobs from building one enormous transaction.
	maxBatchOps   = 256
	maxBatchBytes = 32 << 20 // 32 MiB
)

// Pragmas are SQLite settings applied to every connection.
const (
	// WAL (write-ahead log): new data is appended to a side file (*.db-wal)
	// and merged into the main file later. Readers don't block the writer
	// and the writer doesn't block readers.
	//
	// synchronous=NORMAL: in WAL mode, don't wait for the disk on every
	// commit, only at checkpoints. The database can never be corrupted, but
	// a power cut may lose the last few commits. This is the same trade-off
	// Zerodha made for non-critical data.
	//
	// busy_timeout: if the file is locked, wait up to 5s instead of failing.
	//
	// _txlock=immediate: take the write lock at BEGIN, not at the first
	// write, so a transaction can never fail halfway with "database locked".
	writerPragmas = "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_txlock=immediate"

	// query_only makes reader connections refuse writes, as a safety net.
	readerPragmas = "_pragma=busy_timeout(5000)&_pragma=query_only(1)"
)

const schema = `
CREATE TABLE IF NOT EXISTS blobs (
	key        BLOB PRIMARY KEY,  -- BLOB, not TEXT: Redis keys can be any bytes
	data       BLOB,
	created_at INTEGER NOT NULL,  -- Unix time in milliseconds
	updated_at INTEGER NOT NULL,
	enc        INTEGER NOT NULL DEFAULT 0,  -- 0 = raw, 1 = zstd
	raw_size   INTEGER,                     -- length before compression
	expires_at INTEGER                      -- Unix ms; NULL = never expires
);`

// Columns added after the first version of the table. Databases created
// earlier are upgraded in place with ALTER TABLE; old rows get the default
// (enc = 0: raw, raw_size and expires_at NULL), which is right for them.
var addedColumns = []struct{ name, def string }{
	{"enc", "INTEGER NOT NULL DEFAULT 0"},
	{"raw_size", "INTEGER"},
	{"expires_at", "INTEGER"},
}

// A partial index: only rows that have an expiry are in it, so keys
// without one cost nothing extra on every write. Cleanup uses it to find
// expired rows without scanning the whole table.
const expiryIndex = `CREATE INDEX IF NOT EXISTS blobs_expires_at ON blobs (expires_at) WHERE expires_at IS NOT NULL`

// live is the condition every read and write uses to ignore expired rows.
// ?2 is always "now".
const live = `(expires_at IS NULL OR expires_at > ?2)`

type writeStmts struct {
	set, setKeepTTL, del, expire, persist, cleanup *sql.Stmt
}

func (w writeStmts) all() []*sql.Stmt {
	return []*sql.Stmt{w.set, w.setKeepTTL, w.del, w.expire, w.persist, w.cleanup}
}

// The SET statements are "upserts": insert a new row, or if the key exists,
// replace it. created_at is kept for a live key but reset when the old row
// had already expired (to the user it is a brand-new key).
// Parameters: ?1 key, ?2 now, ?3 data, ?4 enc, ?5 raw_size, ?6 expires_at.
const setSQL = `
	INSERT INTO blobs (key, data, enc, raw_size, expires_at, created_at, updated_at)
	VALUES (?1, ?3, ?4, ?5, ?6, ?2, ?2)
	ON CONFLICT (key) DO UPDATE SET
		data = excluded.data, enc = excluded.enc, raw_size = excluded.raw_size,
		created_at = CASE WHEN blobs.expires_at <= ?2 THEN ?2 ELSE blobs.created_at END,
		updated_at = ?2,
		expires_at = %s`

// OpenSQLite opens (or creates) the database file at path.
func OpenSQLite(path string, opts Options) (*SQLite, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}

	mode, err := parseCheckpointMode(opts.Checkpoint)
	if err != nil {
		return nil, err
	}
	s := &SQLite{
		checkpointMode: mode,
		stopCheckpoint: make(chan struct{}),
		checkpointEnd:  make(chan struct{}),
		path:           path,
		compress:       opts.Compress,
		queue:          make(chan *writeOp, queueSize),
		writerEnd:      make(chan struct{}),
		cleanupChunk:   opts.CleanupChunk,
		stopCleanup:    make(chan struct{}),
		cleanupEnd:     make(chan struct{}),
	}
	if s.cleanupChunk <= 0 {
		s.cleanupChunk = defaultCleanupChunk
	}
	if err := s.open(opts.Readers); err != nil {
		s.closeDBs()
		return nil, err
	}
	go s.runWriter()

	if s.checkpointDB != nil {
		go s.runCheckpointer(s.checkpointDB)
	} else {
		close(s.checkpointEnd)
	}

	interval := opts.CleanupInterval
	if interval == 0 {
		interval = defaultCleanupInterval
	}
	if interval > 0 {
		go s.runCleanup(interval)
	} else {
		close(s.cleanupEnd)
	}
	return s, nil
}

func (s *SQLite) open(readers int) error {
	var err error
	pragmas := writerPragmas
	if s.checkpointMode != CheckpointInline {
		// The writer must never checkpoint by itself.
		pragmas += "&_pragma=wal_autocheckpoint(0)"
	}
	s.writer, err = sql.Open("sqlite", s.path+"?"+pragmas)
	if err != nil {
		return err
	}
	s.writer.SetMaxOpenConns(1)
	s.writer.SetMaxIdleConns(1)
	s.writer.SetConnMaxIdleTime(0) // keep the connection open forever

	// The writer runs first: it creates the file, switches it to WAL mode
	// (which is saved in the file) and creates the table.
	if _, err := s.writer.Exec(schema); err != nil {
		return fmt.Errorf("open %s: %w", s.path, err)
	}
	if err := s.upgradeSchema(); err != nil {
		return fmt.Errorf("upgrade %s: %w", s.path, err)
	}
	if _, err := s.writer.Exec(expiryIndex); err != nil {
		return fmt.Errorf("create expiry index: %w", err)
	}

	// Prepared statements are parsed by SQLite once and reused.
	for _, p := range []struct {
		stmt  **sql.Stmt
		query string
	}{
		{&s.stmts.set, fmt.Sprintf(setSQL, "?6")},
		// KEEPTTL keeps a live key's expiry; an expired old row's expiry
		// is dropped, since that key no longer existed.
		{&s.stmts.setKeepTTL, fmt.Sprintf(setSQL, "CASE WHEN blobs.expires_at > ?2 THEN blobs.expires_at ELSE NULL END")},
		// Deleting an already-expired key does not count as deleting it;
		// cleanup removes that row later.
		{&s.stmts.del, `DELETE FROM blobs WHERE key = ?1 AND ` + live},
		{&s.stmts.expire, `UPDATE blobs SET expires_at = ?3, updated_at = ?2 WHERE key = ?1 AND ` + live},
		{&s.stmts.persist, `UPDATE blobs SET expires_at = NULL, updated_at = ?2 WHERE key = ?1 AND expires_at > ?2`},
		// Delete at most ?3 expired rows. The inner SELECT uses the
		// partial index, so it finds them without scanning the table.
		{&s.stmts.cleanup, `DELETE FROM blobs WHERE rowid IN
			(SELECT rowid FROM blobs WHERE expires_at <= ?2 LIMIT ?3)`},
	} {
		if *p.stmt, err = s.writer.Prepare(p.query); err != nil {
			return err
		}
	}

	s.readers, err = sql.Open("sqlite", s.path+"?"+readerPragmas)
	if err != nil {
		return err
	}
	if readers <= 0 {
		readers = runtime.NumCPU()
	}
	s.readers.SetMaxOpenConns(readers)
	s.readers.SetMaxIdleConns(readers)
	s.readers.SetConnMaxIdleTime(0)

	// Replication snapshots hold a read transaction open for as long as
	// sending the data takes, so they get their own connections instead of
	// tying up the reader pool.
	s.snapDB, err = sql.Open("sqlite", s.path+"?"+readerPragmas)
	if err != nil {
		return err
	}

	if s.checkpointMode == CheckpointBackground {
		s.checkpointDB, err = sql.Open("sqlite", s.path+"?_pragma=busy_timeout(5000)")
		if err != nil {
			return err
		}
		s.checkpointDB.SetMaxOpenConns(1)
		s.checkpointDB.SetConnMaxIdleTime(0)
	}
	return nil
}

func (s *SQLite) upgradeSchema() error {
	rows, err := s.writer.Query(`SELECT name FROM pragma_table_info('blobs')`)
	if err != nil {
		return err
	}
	have := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		have[name] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, c := range addedColumns {
		if !have[c.name] {
			if _, err := s.writer.Exec(`ALTER TABLE blobs ADD COLUMN ` + c.name + ` ` + c.def); err != nil {
				return err
			}
		}
	}
	return nil
}

// ---- Reads: straight to the reader pool ----

func (s *SQLite) Get(key string) ([]byte, bool, error) {
	var (
		data    []byte
		enc     int
		rawSize sql.NullInt64
	)
	err := s.readers.QueryRow(`SELECT data, enc, raw_size FROM blobs WHERE key = ?1 AND `+live,
		[]byte(key), NowMillis()).Scan(&data, &enc, &rawSize)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	// Decompression happens here, in the reading connection's goroutine,
	// so many reads decompress in parallel.
	data, err = decodeValue(data, enc, int(rawSize.Int64))
	if err != nil {
		return nil, false, fmt.Errorf("key %q: %w", key, err)
	}
	if data == nil {
		data = []byte{} // an empty value is stored as NULL; it still exists
	}
	return data, true, nil
}

func (s *SQLite) Exists(keys ...string) (int, error) {
	now := NowMillis()
	total := 0
	for _, k := range keys {
		var one int
		err := s.readers.QueryRow(`SELECT 1 FROM blobs WHERE key = ?1 AND `+live, []byte(k), now).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, err
		}
		total++
	}
	return total, nil
}

func (s *SQLite) ExpiresAt(key string) (int64, bool, error) {
	var at int64
	err := s.readers.QueryRow(`SELECT coalesce(expires_at, 0) FROM blobs WHERE key = ?1 AND `+live,
		[]byte(key), NowMillis()).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return at, true, nil
}

// ---- Writes: through the queue to the writer goroutine ----

func (s *SQLite) Set(key string, value []byte, opts SetOptions) error {
	// Compress here, in the caller's goroutine, not in the writer: the
	// writer is one goroutine per shard, but there is one caller goroutine
	// per client connection, so compression runs on all CPU cores at once.
	stored, enc := encodeValue(value, s.compress)
	if enc == encRaw {
		// The writer reads the value later, so keep a private copy in
		// case the caller reuses its buffer. (Compressed output is
		// already a fresh buffer.)
		stored = append([]byte(nil), value...)
	}
	op := &writeOp{
		kind: opSet, keys: []string{key},
		value: stored, enc: enc, size: len(value),
		expiresAt: opts.ExpiresAt, keepTTL: opts.KeepTTL,
	}
	if err := s.submit(op); err != nil {
		return err
	}
	s.bytesIn.Add(int64(len(value)))
	s.bytesStored.Add(int64(len(stored)))
	return nil
}

// Delete removes the keys in one transaction: either all of them are
// deleted or none are.
func (s *SQLite) Delete(keys ...string) (int, error) {
	op := &writeOp{kind: opDel, keys: keys}
	if err := s.submit(op); err != nil {
		return 0, err
	}
	return op.result, nil
}

func (s *SQLite) Expire(key string, at int64) (bool, error) {
	op := &writeOp{kind: opExpire, keys: []string{key}, expiresAt: at}
	if err := s.submit(op); err != nil {
		return false, err
	}
	return op.result > 0, nil
}

func (s *SQLite) Persist(key string) (bool, error) {
	op := &writeOp{kind: opPersist, keys: []string{key}}
	if err := s.submit(op); err != nil {
		return false, err
	}
	return op.result > 0, nil
}

// RemoveExpired deletes expired rows from disk, one chunk per queued write
// so normal writes are interleaved between chunks. It returns how many rows
// it removed.
func (s *SQLite) RemoveExpired() (int, error) {
	total := 0
	for {
		op := &writeOp{kind: opCleanup, limit: s.cleanupChunk}
		if err := s.submit(op); err != nil {
			return total, err
		}
		total += op.result
		if op.result < s.cleanupChunk {
			return total, nil // fewer than a full chunk: nothing left
		}
		select {
		case <-s.stopCleanup:
			return total, nil
		default:
		}
	}
}

func (s *SQLite) runCleanup(interval time.Duration) {
	defer close(s.cleanupEnd)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.stopCleanup:
			return
		case <-t.C:
			if _, err := s.RemoveExpired(); errors.Is(err, ErrClosed) {
				return
			}
		}
	}
}

// submit puts a write in the queue and waits until its batch has committed.
func (s *SQLite) submit(op *writeOp) error {
	op.done = make(chan error, 1)
	op.queued = time.Now()

	s.closeMu.RLock()
	if s.closed {
		s.closeMu.RUnlock()
		return ErrClosed
	}
	s.queue <- op // blocks if the queue is full
	s.closeMu.RUnlock()

	if op.async {
		return nil
	}
	return <-op.done
}

// runWriter is the only goroutine that writes to the database.
func (s *SQLite) runWriter() {
	defer close(s.writerEnd)

	batch := make([]*writeOp, 0, maxBatchOps)
	for op := range s.queue { // wait for the first write
		batch = append(batch[:0], op)
		size := len(op.value)

		// Then take whatever else is already waiting, without waiting more.
	fill:
		for len(batch) < maxBatchOps && size < maxBatchBytes {
			select {
			case next, ok := <-s.queue:
				if !ok {
					break fill // queue closed; commit what we have, then exit
				}
				batch = append(batch, next)
				size += len(next.value)
			default:
				break fill // queue empty
			}
		}

		s.commit(batch)
		clear(batch) // drop references so values can be garbage collected
	}
}

// commit runs a batch in one transaction and tells every caller the result.
// commit runs a batch. Subscribe requests split it: the writes before one
// commit first, then the subscriber is registered, so it sees every write
// after that exact point and none before.
func (s *SQLite) commit(batch []*writeOp) {
	for len(batch) > 0 {
		n := 0
		for n < len(batch) && batch[n].kind != opSubscribe {
			n++
		}
		if n > 0 {
			s.commitWrites(batch[:n])
		}
		if n < len(batch) {
			s.handleSubscribe(batch[n])
			n++
		}
		batch = batch[n:]
	}
}

func (s *SQLite) commitWrites(batch []*writeOp) {
	s.batches.Add(1)
	s.writeOps.Add(int64(len(batch)))

	errs := make([]error, len(batch))
	start := time.Now()
	for _, op := range batch {
		s.queueWaits.add(start.Sub(op.queued))
	}
	err := s.applyBatch(batch, errs)
	s.commitTimes.add(time.Since(start))
	for i, op := range batch {
		if err != nil {
			errs[i] = err // the transaction failed: nothing in it was saved
		} else if op.kind == opCleanup && errs[i] == nil {
			s.expired.Add(int64(op.result))
		}
		if op.async && errs[i] != nil {
			s.asyncErrors.Add(1)
		}
		op.done <- errs[i]
	}
	if err == nil {
		s.publish(batch, errs)
	}
}

// applyBatch runs the batch's writes inside one transaction. An error from
// a single write is recorded in errs and the other writes still commit; the
// returned error means the whole transaction failed.
func (s *SQLite) applyBatch(batch []*writeOp, errs []error) error {
	tx, err := s.writer.Begin() // BEGIN IMMEDIATE
	if err != nil {
		return err
	}
	defer tx.Rollback() // does nothing once Commit has succeeded

	// One "now" for the whole batch, so every write in it agrees on which
	// keys have expired.
	now := NowMillis()
	for i, op := range batch {
		errs[i] = s.apply(tx, op, now)
	}
	return tx.Commit()
}

func (s *SQLite) apply(tx *sql.Tx, op *writeOp, now int64) error {
	var key []byte
	if len(op.keys) > 0 {
		key = []byte(op.keys[0])
	}
	switch op.kind {
	case opSet:
		stmt := s.stmts.set
		if op.keepTTL {
			stmt = s.stmts.setKeepTTL
		}
		var exp any // NULL unless the key gets an expiry
		if op.expiresAt != 0 {
			exp = op.expiresAt
		}
		_, err := tx.Stmt(stmt).Exec(key, now, op.value, op.enc, op.size, exp)
		return err

	case opDel:
		return s.applyDelete(tx, op, now)

	case opExpire:
		if op.expiresAt <= now { // an expiry in the past deletes the key
			return s.exec(tx, s.stmts.del, op, key, now)
		}
		return s.exec(tx, s.stmts.expire, op, key, now, op.expiresAt)

	case opPersist:
		return s.exec(tx, s.stmts.persist, op, key, now)

	case opCleanup:
		return s.exec(tx, s.stmts.cleanup, op, nil, now, op.limit)

	case opFlush:
		_, err := tx.Exec(`DELETE FROM blobs`)
		return err
	}
	return fmt.Errorf("unknown write kind %d", op.kind)
}

// exec runs stmt and stores the number of affected rows in op.result.
func (s *SQLite) exec(tx *sql.Tx, stmt *sql.Stmt, op *writeOp, args ...any) error {
	res, err := tx.Stmt(stmt).Exec(args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	op.result = int(n)
	return err
}

// applyDelete runs a DEL of several keys as one savepoint, so it stays
// all-or-nothing even though it shares a transaction with other writes.
func (s *SQLite) applyDelete(tx *sql.Tx, op *writeOp, now int64) error {
	if _, err := tx.Exec(`SAVEPOINT del`); err != nil {
		return err
	}
	del := tx.Stmt(s.stmts.del)
	n := 0
	for _, k := range op.keys {
		res, err := del.Exec([]byte(k), now)
		if err == nil {
			var affected int64
			affected, err = res.RowsAffected()
			n += int(affected)
		}
		if err != nil {
			tx.Exec(`ROLLBACK TO del`)
			tx.Exec(`RELEASE del`)
			return err
		}
	}
	if _, err := tx.Exec(`RELEASE del`); err != nil {
		return err
	}
	op.result = n
	return nil
}

// Stats reports write, compression and expiry counters since the store opened.
func (s *SQLite) Stats() Stats {
	return Stats{
		WriteOps:          s.writeOps.Load(),
		WriteBatches:      s.batches.Load(),
		BytesIn:           s.bytesIn.Load(),
		BytesStored:       s.bytesStored.Load(),
		ExpiredKeys:       s.expired.Load(),
		Checkpoints:       s.checkpoints.Load(),
		ForcedCheckpoints: s.forcedCheckpoints.Load(),
		WALBytes:          s.walSize(),
		Commit:            percentiles(s.commitTimes.snapshot()),
		QueueWait:         percentiles(s.queueWaits.snapshot()),
		Checkpoint:        percentiles(s.checkpointTimes.snapshot()),
	}
}

// Close stops cleanup, finishes the writes already queued, then closes the
// database. When the last connection closes, SQLite merges the WAL file
// back into the main database file.
// It is safe to call more than once.
func (s *SQLite) Close() error {
	s.closeOnce.Do(func() {
		close(s.stopCleanup)
		<-s.cleanupEnd // its writes still go through: the queue is open

		s.closeMu.Lock()
		s.closed = true
		close(s.queue) // no sender can be mid-send: they hold closeMu.RLock
		s.closeMu.Unlock()

		<-s.writerEnd
		for _, sub := range s.subs {
			sub.drop()
		}
		close(s.stopCheckpoint)
		<-s.checkpointEnd
		s.closeErr = s.closeDBs()
	})
	return s.closeErr
}

func (s *SQLite) closeDBs() error {
	var errs []error
	for _, st := range s.stmts.all() {
		if st != nil {
			errs = append(errs, st.Close())
		}
	}
	// The writer closes last: closing the last connection checkpoints the
	// WAL into the main file and deletes it.
	for _, db := range []*sql.DB{s.snapDB, s.checkpointDB, s.readers, s.writer} {
		if db != nil {
			errs = append(errs, db.Close())
		}
	}
	return errors.Join(errs...)
}
