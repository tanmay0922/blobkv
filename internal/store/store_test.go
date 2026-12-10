package store

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

// Every Store must behave the same way, so one set of tests runs against
// each implementation. This is called a "contract test".
func stores(t *testing.T) map[string]func(t *testing.T) Store {
	return map[string]func(t *testing.T) Store{
		"memory": func(t *testing.T) Store { return NewMemory() },
		"sqlite": func(t *testing.T) Store {
			s, err := OpenSQLite(filepath.Join(t.TempDir(), "test.db"), Options{})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
		"sharded": func(t *testing.T) Store {
			s, err := OpenSharded(t.TempDir(), 8, Options{})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
		"sharded+zstd": func(t *testing.T) Store {
			s, err := OpenSharded(t.TempDir(), 8, Options{Compress: true})
			if err != nil {
				t.Fatal(err)
			}
			return s
		},
	}
}

func TestStoreContract(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			defer s.Close()

			mustGet := func(key string, want []byte, wantOK bool) {
				t.Helper()
				got, ok, err := s.Get(key)
				if err != nil {
					t.Fatal(err)
				}
				if ok != wantOK || !bytes.Equal(got, want) {
					t.Fatalf("Get(%q) = %q, %v; want %q, %v", key, got, ok, want, wantOK)
				}
			}
			mustCount := func(f func(...string) (int, error), keys []string, want int) {
				t.Helper()
				n, err := f(keys...)
				if err != nil {
					t.Fatal(err)
				}
				if n != want {
					t.Fatalf("got %d for %q, want %d", n, keys, want)
				}
			}

			mustGet("a", nil, false)

			if err := s.Set("a", []byte("one"), SetOptions{}); err != nil {
				t.Fatal(err)
			}
			mustGet("a", []byte("one"), true)

			// Overwrite.
			if err := s.Set("a", []byte("two"), SetOptions{}); err != nil {
				t.Fatal(err)
			}
			mustGet("a", []byte("two"), true)

			// Empty value: the key exists, with zero bytes.
			if err := s.Set("empty", []byte{}, SetOptions{}); err != nil {
				t.Fatal(err)
			}
			mustGet("empty", []byte{}, true)

			// Binary keys and values.
			bin := []byte{0, 1, 2, 0xff, '\r', '\n'}
			if err := s.Set(string(bin), bin, SetOptions{}); err != nil {
				t.Fatal(err)
			}
			mustGet(string(bin), bin, true)

			// Keys that differ only by case are different keys.
			if err := s.Set("A", []byte("upper"), SetOptions{}); err != nil {
				t.Fatal(err)
			}
			mustGet("a", []byte("two"), true)

			mustCount(s.Exists, []string{"a", "a", "missing", "empty"}, 3)
			mustCount(s.Delete, []string{"a", "a", "missing"}, 1)
			mustGet("a", nil, false)
			mustCount(s.Exists, []string{"a"}, 0)

			// The caller may reuse its buffer after Set.
			buf := []byte("orig")
			if err := s.Set("buf", buf, SetOptions{}); err != nil {
				t.Fatal(err)
			}
			copy(buf, "XXXX")
			mustGet("buf", []byte("orig"), true)
		})
	}
}

func TestStoreConcurrent(t *testing.T) {
	for name, open := range stores(t) {
		t.Run(name, func(t *testing.T) {
			s := open(t)
			defer s.Close()

			var wg sync.WaitGroup
			for w := 0; w < 20; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 50; i++ {
						k := fmt.Sprintf("w%d-k%d", w, i)
						if err := s.Set(k, []byte(k), SetOptions{}); err != nil {
							t.Error(err)
							return
						}
						v, ok, err := s.Get(k)
						if err != nil || !ok || string(v) != k {
							t.Errorf("Get(%q) = %q, %v, %v", k, v, ok, err)
							return
						}
					}
				}()
			}
			wg.Wait()
		})
	}
}

func TestSQLitePersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "persist.db")

	s, err := OpenSQLite(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("survivor", []byte("still here"), SetOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// "Restart": open the same file again.
	s, err = OpenSQLite(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	v, ok, err := s.Get("survivor")
	if err != nil || !ok || string(v) != "still here" {
		t.Fatalf("after reopen: Get = %q, %v, %v", v, ok, err)
	}
}

func TestSQLiteLargeValue(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "large.db"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	big := bytes.Repeat([]byte("0123456789abcdef"), 5<<20/16) // 5 MiB
	if err := s.Set("big", big, SetOptions{}); err != nil {
		t.Fatal(err)
	}
	v, ok, err := s.Get("big")
	if err != nil || !ok || !bytes.Equal(v, big) {
		t.Fatalf("5 MiB value did not round-trip (ok=%v, err=%v, len=%d)", ok, err, len(v))
	}
}
