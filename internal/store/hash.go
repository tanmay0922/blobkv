package store

// ShardOf decides which shard (0 to n-1) a key lives in.
//
// It must give the same answer for the same key forever, on every machine:
// if it ever changed, keys would be looked up in the wrong file and appear
// to be lost. TestShardOfIsStable locks the current behaviour in.
//
// It works in two stages:
//
//  1. hashKey turns the key (any bytes) into a well-mixed 64-bit number.
//  2. jumpHash turns that number into a shard number using "jump consistent
//     hashing" (Lamping & Veach, Google, 2014).
//
// Why not simply hash % n? Because changing n would move almost every key.
// Going from 4 to 5 shards, hash % n moves ~80% of keys to a different
// shard; jump hashing moves only the ~20% that must move to fill the new
// shard, and never moves a key between two old shards.
func ShardOf(key string, n int) int {
	return jumpHash(hashKey(key), n)
}

// hashKey is 64-bit FNV-1a followed by a SplitMix64 "finalizer".
//
// FNV-1a is simple and fast, but for short, similar keys (user:1, user:2...)
// its output differs mostly in the low bits. The finalizer stirs every input
// bit into every output bit, so nearby keys get unrelated hashes.
func hashKey(key string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}

	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

// jumpHash maps a 64-bit key to a bucket in [0, n).
//
// The idea: imagine growing from 1 bucket to n, one at a time. Each time a
// bucket is added, a key jumps to the new bucket with probability 1/(size),
// which is exactly the share the new bucket needs. The loop uses the key as
// a random seed to skip straight to the last jump, so it takes about ln(n)
// steps instead of n.
func jumpHash(key uint64, n int) int {
	if n <= 0 {
		panic("jumpHash: n must be positive")
	}
	var b, j int64 = -1, 0
	for j < int64(n) {
		b = j
		key = key*2862933555777941757 + 1
		j = int64(float64(b+1) * (float64(int64(1)<<31) / float64((key>>33)+1)))
	}
	return int(b)
}
