package store

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestShardedSpreadsKeysAcrossFiles(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenSharded(dir, 4, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 400; i++ {
		if err := s.Set(fmt.Sprintf("k%d", i), []byte("v"), SetOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	// Each key must be in exactly the shard ShardOf names, and every shard
	// should hold some keys.
	for i, shard := range s.shards {
		var n int
		if err := shard.readers.QueryRow(`SELECT count(*) FROM blobs`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Errorf("shard %d is empty", i)
		}
		rows, err := shard.readers.Query(`SELECT key FROM blobs`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var k []byte
			rows.Scan(&k)
			if want := ShardOf(string(k), 4); want != i {
				t.Errorf("key %q stored in shard %d, ShardOf says %d", k, i, want)
			}
		}
		rows.Close()
	}
	s.Close()

	// The data survives a restart with the same shard count.
	s, err = OpenSharded(dir, 4, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	n, err := s.Exists(testKeysWithPrefix("k", 400)...)
	if err != nil || n != 400 {
		t.Fatalf("after reopen: %d of 400 keys exist (err %v)", n, err)
	}
}

func testKeysWithPrefix(prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return keys
}

func TestShardedRefusesDifferentShardCount(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenSharded(dir, 4, Options{})
	if err != nil {
		t.Fatal(err)
	}
	s.Close()

	_, err = OpenSharded(dir, 8, Options{})
	if err == nil || !strings.Contains(err.Error(), "written with 4 shards") {
		t.Fatalf("expected a shard count mismatch error, got %v", err)
	}
}

func TestShardedRefusesUnknownDatabaseFiles(t *testing.T) {
	dir := t.TempDir()
	// e.g. the single-file database from an older blobkv version
	if err := os.WriteFile(filepath.Join(dir, "blobkv.db"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := OpenSharded(dir, 4, Options{})
	if err == nil || !strings.Contains(err.Error(), "no meta.json") {
		t.Fatalf("expected an error about existing files, got %v", err)
	}
}

func TestShardedRejectsBadShardCount(t *testing.T) {
	for _, n := range []int{0, -1, MaxShards + 1} {
		if _, err := OpenSharded(t.TempDir(), n, Options{}); err == nil {
			t.Errorf("OpenSharded with %d shards: expected an error", n)
		}
	}
}
