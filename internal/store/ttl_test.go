package store

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TTL behaviour every Store must share.
func TestTTLContract(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			defer s.Close()
			now := NowMillis()
			hour := int64(3_600_000)

			mustExp := func(key string, want int64, wantOK bool) {
				t.Helper()
				at, ok, err := s.ExpiresAt(key)
				if err != nil || ok != wantOK || at != want {
					t.Fatalf("ExpiresAt(%q) = %d, %v, %v; want %d, %v", key, at, ok, err, want, wantOK)
				}
			}
			mustBool := func(got bool, err error, want bool, what string) {
				t.Helper()
				if err != nil || got != want {
					t.Fatalf("%s = %v, %v; want %v", what, got, err, want)
				}
			}

			// No expiry by default; missing keys report "not found".
			s.Set("plain", []byte("v"), SetOptions{})
			mustExp("plain", 0, true)
			mustExp("missing", 0, false)

			// Set with an expiry; a plain Set clears it again.
			s.Set("k", []byte("v"), SetOptions{ExpiresAt: now + hour})
			mustExp("k", now+hour, true)
			s.Set("k", []byte("v2"), SetOptions{})
			mustExp("k", 0, true)

			// KEEPTTL keeps it.
			s.Set("k", []byte("v3"), SetOptions{ExpiresAt: now + hour})
			s.Set("k", []byte("v4"), SetOptions{KeepTTL: true})
			mustExp("k", now+hour, true)
			if v, _, _ := s.Get("k"); string(v) != "v4" {
				t.Fatalf("KEEPTTL set: value %q, want v4", v)
			}

			// KEEPTTL on a new key: no expiry.
			s.Set("fresh", []byte("v"), SetOptions{KeepTTL: true})
			mustExp("fresh", 0, true)

			// Expire and Persist.
			ok, err := s.Expire("plain", now+2*hour)
			mustBool(ok, err, true, "Expire(plain)")
			mustExp("plain", now+2*hour, true)
			ok, err = s.Persist("plain")
			mustBool(ok, err, true, "Persist(plain)")
			mustExp("plain", 0, true)
			ok, err = s.Persist("plain")
			mustBool(ok, err, false, "Persist(plain) with no expiry")
			ok, err = s.Expire("missing", now+hour)
			mustBool(ok, err, false, "Expire(missing)")
			ok, err = s.Persist("missing")
			mustBool(ok, err, false, "Persist(missing)")

			// An expiry in the past deletes the key.
			ok, err = s.Expire("plain", now-1)
			mustBool(ok, err, true, "Expire(plain, past)")
			mustExp("plain", 0, false)

			// A key that expires disappears from every read, even before
			// cleanup has removed it from disk.
			s.Set("short", []byte("v"), SetOptions{ExpiresAt: NowMillis() + 40})
			if n, _ := s.Exists("short"); n != 1 {
				t.Fatal("short-lived key should exist before it expires")
			}
			time.Sleep(80 * time.Millisecond)
			if _, ok, _ := s.Get("short"); ok {
				t.Fatal("Get returned an expired key")
			}
			if n, _ := s.Exists("short"); n != 0 {
				t.Fatal("Exists counted an expired key")
			}
			mustExp("short", 0, false)
			ok, err = s.Expire("short", NowMillis()+hour)
			mustBool(ok, err, false, "Expire(expired key)")
			ok, err = s.Persist("short")
			mustBool(ok, err, false, "Persist(expired key)")
			if n, _ := s.Delete("short"); n != 0 {
				t.Fatalf("Delete of an expired key returned %d, want 0", n)
			}

			// Setting an expired key again makes a fresh key.
			s.Set("short2", []byte("old"), SetOptions{ExpiresAt: NowMillis() + 20})
			time.Sleep(50 * time.Millisecond)
			s.Set("short2", []byte("new"), SetOptions{KeepTTL: true})
			mustExp("short2", 0, true)
			if v, _, _ := s.Get("short2"); string(v) != "new" {
				t.Fatalf("got %q, want new", v)
			}
		})
	}
}

func TestCleanupRemovesExpiredRows(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "ttl.db"), Options{CleanupInterval: -1, CleanupChunk: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	soon := NowMillis() + 30
	for i := 0; i < 350; i++ {
		s.Set(fmt.Sprintf("tmp%d", i), []byte("v"), SetOptions{ExpiresAt: soon})
	}
	for i := 0; i < 50; i++ {
		s.Set(fmt.Sprintf("keep%d", i), []byte("v"), SetOptions{})
	}
	s.Set("later", []byte("v"), SetOptions{ExpiresAt: NowMillis() + 3_600_000})

	rows := func() int {
		var n int
		s.readers.QueryRow(`SELECT count(*) FROM blobs`).Scan(&n)
		return n
	}
	if got := rows(); got != 401 {
		t.Fatalf("%d rows before expiry, want 401", got)
	}

	time.Sleep(60 * time.Millisecond)
	// Expired rows are hidden but still on disk until cleanup runs.
	if got := rows(); got != 401 {
		t.Fatalf("%d rows before cleanup, want 401", got)
	}

	n, err := s.RemoveExpired()
	if err != nil || n != 350 {
		t.Fatalf("RemoveExpired = %d, %v; want 350", n, err)
	}
	if got := rows(); got != 51 {
		t.Fatalf("%d rows after cleanup, want 51", got)
	}
	// 350 rows in chunks of 100 = 4 separate cleanup writes, each its own
	// queue item so normal writes can go in between.
	if st := s.Stats(); st.ExpiredKeys != 350 {
		t.Fatalf("ExpiredKeys = %d, want 350", st.ExpiredKeys)
	}
}

func TestBackgroundCleanupRuns(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "bg.db"), Options{CleanupInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	s.Set("gone", []byte("v"), SetOptions{ExpiresAt: NowMillis() + 10})
	deadline := time.Now().Add(2 * time.Second)
	for s.Stats().ExpiredKeys == 0 {
		if time.Now().After(deadline) {
			t.Fatal("background cleanup never removed the expired key")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Cleanup must find expired rows through the partial index, not by
// scanning the whole table (which would be slow with millions of keys).
func TestCleanupUsesExpiryIndex(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "plan.db"), Options{CleanupInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	rows, err := s.writer.Query(`EXPLAIN QUERY PLAN SELECT rowid FROM blobs WHERE expires_at <= ?2 LIMIT ?3`, nil, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		rows.Scan(&id, &parent, &unused, &detail)
		plan = append(plan, detail)
	}
	if !strings.Contains(strings.Join(plan, " "), "blobs_expires_at") {
		t.Fatalf("cleanup query does not use the expiry index: %v", plan)
	}
}

// A database from before expires_at existed gets the column and index.
func TestUpgradeAddsExpiry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	s, err := OpenSQLite(path, Options{CleanupInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	// Turn the file back into the old layout: no expiry index or column.
	for _, q := range []string{`DROP INDEX blobs_expires_at`, `ALTER TABLE blobs DROP COLUMN expires_at`} {
		if _, err := s.writer.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	s.Close()

	s, err = OpenSQLite(path, Options{CleanupInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Set("k", []byte("v"), SetOptions{ExpiresAt: NowMillis() + 1000}); err != nil {
		t.Fatalf("Set with expiry after upgrade: %v", err)
	}
	if at, ok, err := s.ExpiresAt("k"); err != nil || !ok || at == 0 {
		t.Fatalf("ExpiresAt after upgrade = %d, %v, %v", at, ok, err)
	}
}
