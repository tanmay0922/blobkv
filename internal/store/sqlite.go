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
type SQLite struct {
	path     string
	compress bool
	writer   *sql.DB
	readers  *sql.DB

	setStmt *sql.Stmt
	delStmt *sql.Stmt

	queue     chan *writeOp
	closeMu   sync.RWMutex // guards closed and sending on queue
	closed    bool
	writerEnd chan struct{} // closed when the writer goroutine exits

	batches     atomic.Int64
	writeOps    atomic.Int64
	bytesIn     atomic.Int64 // value bytes received by SET
	bytesStored atomic.Int64 // value bytes written to disk after compression
}

// Options configures a SQLite store.
type Options struct {
	// Readers is the number of parallel read connections (0 = one per core).
	Readers int
	// Compress stores values compressed with zstd when that saves space.
	Compress bool
}

// writeOp is one write waiting in the queue.
type writeOp struct {
	set   bool     // true: SET key = value; false: DEL keys
	keys  []string // one key for a SET, one or more for a DEL
	value []byte   // as stored: possibly compressed
	enc   int      // encRaw or encZstd
	size  int      // original (uncompressed) length

	deleted int        // DEL result: how many keys existed
	done    chan error // receives the outcome once the batch commits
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
	raw_size   INTEGER                      -- length before compression
);`

// Columns added after the first version of the table. Databases created
// earlier are upgraded in place with ALTER TABLE; old rows get enc = 0
// (raw) and raw_size = NULL, which is exactly right for them.
var addedColumns = []struct{ name, def string }{
	{"enc", "INTEGER NOT NULL DEFAULT 0"},
	{"raw_size", "INTEGER"},
}

// OpenSQLite opens (or creates) the database file at path.
func OpenSQLite(path string, opts Options) (*SQLite, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}

	s := &SQLite{
		path:      path,
		compress:  opts.Compress,
		queue:     make(chan *writeOp, queueSize),
		writerEnd: make(chan struct{}),
	}
	if err := s.open(opts.Readers); err != nil {
		s.closeDBs()
		return nil, err
	}
	go s.runWriter()
	return s, nil
}

func (s *SQLite) open(readers int) error {
	var err error
	s.writer, err = sql.Open("sqlite", s.path+"?"+writerPragmas)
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

	// Prepared statements are parsed by SQLite once and reused.
	// "Upsert": insert a new row, or if the key exists, replace its data
	// while keeping the original created_at.
	s.setStmt, err = s.writer.Prepare(`
		INSERT INTO blobs (key, data, enc, raw_size, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT (key) DO UPDATE SET
			data = excluded.data, enc = excluded.enc, raw_size = excluded.raw_size,
			updated_at = excluded.updated_at`)
	if err != nil {
		return err
	}
	s.delStmt, err = s.writer.Prepare(`DELETE FROM blobs WHERE key = ?`)
	if err != nil {
		return err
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

func (s *SQLite) Get(key string) ([]byte, bool, error) {
	var (
		data    []byte
		enc     int
		rawSize sql.NullInt64
	)
	err := s.readers.QueryRow(`SELECT data, enc, raw_size FROM blobs WHERE key = ?`, []byte(key)).
		Scan(&data, &enc, &rawSize)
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

func (s *SQLite) Set(key string, value []byte) error {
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
	op := &writeOp{set: true, keys: []string{key}, value: stored, enc: enc, size: len(value)}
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
	op := &writeOp{keys: keys}
	if err := s.submit(op); err != nil {
		return 0, err
	}
	return op.deleted, nil
}

func (s *SQLite) Exists(keys ...string) (int, error) {
	total := 0
	for _, k := range keys {
		var one int
		err := s.readers.QueryRow(`SELECT 1 FROM blobs WHERE key = ?`, []byte(k)).Scan(&one)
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

// submit puts a write in the queue and waits until its batch has committed.
func (s *SQLite) submit(op *writeOp) error {
	op.done = make(chan error, 1)

	s.closeMu.RLock()
	if s.closed {
		s.closeMu.RUnlock()
		return ErrClosed
	}
	s.queue <- op // blocks if the queue is full
	s.closeMu.RUnlock()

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
func (s *SQLite) commit(batch []*writeOp) {
	s.batches.Add(1)
	s.writeOps.Add(int64(len(batch)))

	errs := make([]error, len(batch))
	err := s.applyBatch(batch, errs)
	for i, op := range batch {
		if err != nil {
			op.done <- err // the transaction failed: nothing in it was saved
		} else {
			op.done <- errs[i]
		}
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

	setStmt, delStmt := tx.Stmt(s.setStmt), tx.Stmt(s.delStmt)
	now := time.Now().UnixMilli()

	for i, op := range batch {
		if op.set {
			_, errs[i] = setStmt.Exec([]byte(op.keys[0]), op.value, op.enc, op.size, now, now)
			continue
		}
		// A DEL of several keys runs as one savepoint, so it stays
		// all-or-nothing even though it shares a transaction with others.
		errs[i] = s.applyDelete(tx, delStmt, op)
	}
	return tx.Commit()
}

func (s *SQLite) applyDelete(tx *sql.Tx, delStmt *sql.Stmt, op *writeOp) error {
	if _, err := tx.Exec(`SAVEPOINT del`); err != nil {
		return err
	}
	n := 0
	for _, k := range op.keys {
		res, err := delStmt.Exec([]byte(k))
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
	op.deleted = n
	return nil
}

// Stats reports write and compression counters since the store opened.
func (s *SQLite) Stats() Stats {
	return Stats{
		WriteOps:     s.writeOps.Load(),
		WriteBatches: s.batches.Load(),
		BytesIn:      s.bytesIn.Load(),
		BytesStored:  s.bytesStored.Load(),
	}
}

// Close finishes the writes already queued, then closes the database. When
// the last connection closes, SQLite merges the WAL file back into the main
// database file.
func (s *SQLite) Close() error {
	s.closeMu.Lock()
	if s.closed {
		s.closeMu.Unlock()
		return nil
	}
	s.closed = true
	close(s.queue) // no sender can be mid-send: they hold closeMu.RLock
	s.closeMu.Unlock()

	<-s.writerEnd
	return s.closeDBs()
}

func (s *SQLite) closeDBs() error {
	var errs []error
	for _, st := range []*sql.Stmt{s.setStmt, s.delStmt} {
		if st != nil {
			errs = append(errs, st.Close())
		}
	}
	for _, db := range []*sql.DB{s.readers, s.writer} {
		if db != nil {
			errs = append(errs, db.Close())
		}
	}
	return errors.Join(errs...)
}
