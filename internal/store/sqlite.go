package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver: no C compiler (CGo) needed
)

// SQLite is a Store that keeps blobs in a single SQLite database file, so
// data survives restarts.
//
// SQLite allows many readers at once but only one writer at a time. To match
// that, the store holds two connection pools to the same file:
//
//   - writer: exactly one connection. Writes queue up in Go instead of
//     fighting over SQLite's write lock and failing with "database is locked".
//   - readers: several read-only connections, which in WAL mode can all read
//     at the same time as the writer is writing.
//
// That single writer is the bottleneck: Sharded (step 3) runs many SQLite
// files side by side, and group commit (step 4) will batch writes.
type SQLite struct {
	path    string
	writer  *sql.DB
	readers *sql.DB
}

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
	writerPragmas = "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_txlock=immediate"

	// query_only makes reader connections refuse writes, as a safety net.
	readerPragmas = "_pragma=busy_timeout(5000)&_pragma=query_only(1)"
)

const schema = `
CREATE TABLE IF NOT EXISTS blobs (
	key        BLOB PRIMARY KEY,  -- BLOB, not TEXT: Redis keys can be any bytes
	data       BLOB,
	created_at INTEGER NOT NULL,  -- Unix time in milliseconds
	updated_at INTEGER NOT NULL
);`

// OpenSQLite opens (or creates) the database file at path, with up to
// readers parallel read connections (0 means one per CPU core).
func OpenSQLite(path string, readers int) (*SQLite, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}

	writer, err := sql.Open("sqlite", path+"?"+writerPragmas)
	if err != nil {
		return nil, err
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)
	writer.SetConnMaxIdleTime(0) // keep the connection open forever

	// The writer runs first: it creates the file, switches it to WAL mode
	// (which is saved in the file) and creates the table.
	if _, err := writer.Exec(schema); err != nil {
		writer.Close()
		return nil, fmt.Errorf("open %s: %w", path, err)
	}

	readPool, err := sql.Open("sqlite", path+"?"+readerPragmas)
	if err != nil {
		writer.Close()
		return nil, err
	}
	if readers <= 0 {
		readers = runtime.NumCPU()
	}
	readPool.SetMaxOpenConns(readers)
	readPool.SetMaxIdleConns(readers)
	readPool.SetConnMaxIdleTime(0)

	return &SQLite{path: path, writer: writer, readers: readPool}, nil
}

func (s *SQLite) Get(key string) ([]byte, bool, error) {
	var data []byte
	err := s.readers.QueryRow(`SELECT data FROM blobs WHERE key = ?`, []byte(key)).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if data == nil {
		data = []byte{} // an empty value is stored as NULL; it still exists
	}
	return data, true, nil
}

func (s *SQLite) Set(key string, value []byte) error {
	now := time.Now().UnixMilli()
	// "Upsert": insert a new row, or if the key exists, replace its data
	// while keeping the original created_at.
	_, err := s.writer.Exec(`
		INSERT INTO blobs (key, data, created_at, updated_at) VALUES (?, ?, ?, ?)
		ON CONFLICT (key) DO UPDATE SET data = excluded.data, updated_at = excluded.updated_at`,
		[]byte(key), value, now, now)
	return err
}

func (s *SQLite) Delete(keys ...string) (int, error) {
	// One transaction for all keys: either every delete happens or none do,
	// and SQLite only has to commit once.
	tx, err := s.writer.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback() // does nothing if Commit succeeded

	stmt, err := tx.Prepare(`DELETE FROM blobs WHERE key = ?`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()

	total := 0
	for _, k := range keys {
		res, err := stmt.Exec([]byte(k))
		if err != nil {
			return 0, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, err
		}
		total += int(n)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return total, nil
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

// Close closes both pools. When the last connection closes, SQLite merges
// the WAL file back into the main database file.
func (s *SQLite) Close() error {
	return errors.Join(s.readers.Close(), s.writer.Close())
}
