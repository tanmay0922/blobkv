package store

import (
	"bytes"
	"crypto/rand"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/tanmay0922/blobkv/internal/payload"
)

// storedRow reads how a key is stored on disk, bypassing decompression.
func storedRow(t *testing.T, s *SQLite, key string) (size, enc int) {
	t.Helper()
	err := s.readers.QueryRow(`SELECT coalesce(length(data), 0), enc FROM blobs WHERE key = ?`, []byte(key)).Scan(&size, &enc)
	if err != nil {
		t.Fatal(err)
	}
	return size, enc
}

func TestCompressionChoosesEncoding(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "c.db"), Options{Compress: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	random := make([]byte, 64<<10)
	rand.Read(random)

	cases := []struct {
		name    string
		value   []byte
		wantEnc int
	}{
		{"JSON layout is compressed", payload.Layout(1, 64<<10), encZstd},
		{"small value stays raw", []byte(`{"theme":"dark"}`), encRaw},
		{"random bytes stay raw (they don't shrink)", random, encRaw},
		{"empty value stays raw", []byte{}, encRaw},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := s.Set(c.name, c.value, SetOptions{}); err != nil {
				t.Fatal(err)
			}
			size, enc := storedRow(t, s, c.name)
			if enc != c.wantEnc {
				t.Fatalf("stored with encoding %d, want %d", enc, c.wantEnc)
			}
			if enc == encZstd {
				t.Logf("%d bytes stored as %d (%.1fx smaller)", len(c.value), size, float64(len(c.value))/float64(size))
			}
			got, ok, err := s.Get(c.name)
			if err != nil || !ok || !bytes.Equal(got, c.value) {
				t.Fatalf("value did not round-trip (ok=%v, err=%v)", ok, err)
			}
		})
	}
}

// Data written with compression off must stay readable with it on, and the
// other way round: every row records its own encoding.
func TestCompressionSettingCanChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "switch.db")
	v1, v2 := payload.Layout(1, 8<<10), payload.Layout(2, 8<<10)

	s, _ := OpenSQLite(path, Options{Compress: false})
	s.Set("written-raw", v1, SetOptions{})
	s.Close()

	s, _ = OpenSQLite(path, Options{Compress: true})
	s.Set("written-zstd", v2, SetOptions{})
	s.Close()

	s, _ = OpenSQLite(path, Options{Compress: false})
	defer s.Close()
	for k, want := range map[string][]byte{"written-raw": v1, "written-zstd": v2} {
		got, ok, err := s.Get(k)
		if err != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf("%s: did not round-trip (ok=%v, err=%v)", k, ok, err)
		}
	}
}

// A database created before the enc and raw_size columns existed is
// upgraded on open, and its old rows read back unchanged.
func TestUpgradeFromOldSchema(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = old.Exec(`
		CREATE TABLE blobs (key BLOB PRIMARY KEY, data BLOB, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
		INSERT INTO blobs VALUES (CAST('legacy' AS BLOB), CAST('old value' AS BLOB), 1, 1);`)
	old.Close()
	if err != nil {
		t.Fatal(err)
	}

	s, err := OpenSQLite(path, Options{Compress: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, ok, err := s.Get("legacy")
	if err != nil || !ok || string(got) != "old value" {
		t.Fatalf("legacy row: got %q, %v, %v", got, ok, err)
	}
	big := payload.Layout(3, 16<<10)
	if err := s.Set("new", big, SetOptions{}); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := s.Get("new"); !bytes.Equal(got, big) {
		t.Fatal("new value after upgrade did not round-trip")
	}
}

func TestCorruptCompressedValueIsAnError(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "bad.db"), Options{Compress: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, err = s.writer.Exec(`INSERT INTO blobs (key, data, enc, raw_size, created_at, updated_at)
		VALUES (CAST('bad' AS BLOB), CAST('not zstd at all' AS BLOB), 1, 100, 0, 0)`)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Get("bad"); err == nil {
		t.Fatal("expected an error for a corrupt compressed value")
	}
}

func TestCompressionStats(t *testing.T) {
	s, err := OpenSharded(t.TempDir(), 4, Options{Compress: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := uint64(0); i < 20; i++ {
		if err := s.Set(string(rune('a'+i)), payload.Layout(i, 32<<10), SetOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	st := s.Stats()
	if st.BytesIn == 0 || st.BytesStored >= st.BytesIn/2 {
		t.Fatalf("expected JSON to compress at least 2x: in=%d stored=%d", st.BytesIn, st.BytesStored)
	}
	t.Logf("compression ratio %.1fx", float64(st.BytesIn)/float64(st.BytesStored))
}

func BenchmarkCompress64K(b *testing.B) {
	v := payload.Layout(1, 64<<10)
	b.SetBytes(int64(len(v)))
	for i := 0; i < b.N; i++ {
		encodeValue(v, true)
	}
}

func BenchmarkDecompress64K(b *testing.B) {
	v := payload.Layout(1, 64<<10)
	c, _ := encodeValue(v, true)
	b.SetBytes(int64(len(v)))
	for i := 0; i < b.N; i++ {
		decodeValue(c, encZstd, len(v))
	}
}
