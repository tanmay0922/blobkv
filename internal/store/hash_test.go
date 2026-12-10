package store

import (
	"fmt"
	"testing"
)

// TestShardOfIsStable pins known answers. If this fails, the hash function
// changed, and existing data would be looked up in the wrong shard files.
// Never "fix" this test by updating the numbers unless you also migrate data.
func TestShardOfIsStable(t *testing.T) {
	golden := []struct {
		key           string
		n1, n16, n100 int
	}{
		{"", 0, 11, 81},
		{"a", 0, 9, 57},
		{"user:1", 0, 1, 91},
		{"user:2", 0, 12, 30},
		{"layout:42", 0, 3, 38},
		{"tanmay", 0, 4, 46},
		{"\x00\xff", 0, 14, 22},
	}
	for _, g := range golden {
		for _, c := range []struct{ n, want int }{{1, g.n1}, {16, g.n16}, {100, g.n100}} {
			if got := ShardOf(g.key, c.n); got != c.want {
				t.Errorf("ShardOf(%q, %d) = %d, want %d", g.key, c.n, got, c.want)
			}
		}
	}
}

func testKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("user:%d", i)
	}
	return keys
}

// Keys should spread evenly, so no shard becomes a hot spot.
func TestShardOfIsBalanced(t *testing.T) {
	const shards, numKeys = 16, 160_000
	counts := make([]int, shards)
	for _, k := range testKeys(numKeys) {
		i := ShardOf(k, shards)
		if i < 0 || i >= shards {
			t.Fatalf("ShardOf(%q) = %d, out of range", k, i)
		}
		counts[i]++
	}
	mean := numKeys / shards
	for i, c := range counts {
		if c < mean*95/100 || c > mean*105/100 {
			t.Errorf("shard %d has %d keys, more than 5%% away from the mean %d", i, c, mean)
		}
	}
	t.Logf("keys per shard: %v", counts)
}

// Growing from n to n+1 shards should move only ~1/(n+1) of the keys, and
// only into the new shard. Compare with plain hash % n, which moves most keys.
func TestShardOfMinimalMovement(t *testing.T) {
	keys := testKeys(100_000)
	for _, n := range []int{1, 4, 8, 16} {
		moved, movedModulo := 0, 0
		for _, k := range keys {
			before, after := ShardOf(k, n), ShardOf(k, n+1)
			if before != after {
				moved++
				if after != n {
					t.Fatalf("%d→%d shards: key %q moved between old shards %d→%d", n, n+1, k, before, after)
				}
			}
			h := hashKey(k)
			if h%uint64(n) != h%uint64(n+1) {
				movedModulo++
			}
		}
		got := float64(moved) / float64(len(keys))
		ideal := 1 / float64(n+1)
		if got < ideal*0.9 || got > ideal*1.1 {
			t.Errorf("%d→%d shards: moved %.1f%% of keys, want about %.1f%%", n, n+1, got*100, ideal*100)
		}
		t.Logf("%2d→%2d shards: jump hash moved %4.1f%% (ideal %4.1f%%), hash %% n would move %4.1f%%",
			n, n+1, got*100, ideal*100, float64(movedModulo)/float64(len(keys))*100)
	}
}

func BenchmarkShardOf(b *testing.B) {
	for i := 0; i < b.N; i++ {
		ShardOf("layout:user:123456:chart", 16)
	}
}
