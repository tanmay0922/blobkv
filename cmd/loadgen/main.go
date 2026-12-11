// Command loadgen benchmarks blobkv (or any Redis-compatible server) with
// realistic JSON chart layouts, using the standard go-redis client.
//
//	go run ./cmd/loadgen -clients 64 -n 30000 -size 65536 -writes 0.5
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/tanmay0922/blobkv/internal/payload"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "server address")
	clients := flag.Int("clients", 64, "parallel connections")
	total := flag.Int("n", 30000, "total requests")
	size := flag.Int("size", 64<<10, "approximate value size in bytes")
	writes := flag.Float64("writes", 1.0, "fraction of requests that are SET (rest are GET)")
	keyspace := flag.Int("keys", 20000, "number of distinct keys")
	clusterMode := flag.Bool("cluster", false, "treat -addr as a seed node of a cluster (comma-separated for several)")
	jsonOut := flag.Bool("json", false, "print one JSON object with the results instead of text")
	flag.Parse()

	ctx := context.Background()
	var rdb redis.UniversalClient
	if *clusterMode {
		rdb = redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(*addr, ","), PoolSize: *clients, Protocol: 2})
	} else {
		rdb = redis.NewClient(&redis.Options{Addr: *addr, PoolSize: *clients, Protocol: 2})
	}
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		fmt.Fprintln(os.Stderr, "cannot reach server:", err)
		os.Exit(1)
	}

	// A pool of distinct payloads, so values differ like real user data.
	values := make([][]byte, 256)
	rawBytes := 0
	for i := range values {
		values[i] = payload.Layout(uint64(i), *size)
		rawBytes += len(values[i])
	}
	avgSize := rawBytes / len(values)

	// If reads are part of the mix, fill the keyspace first so GETs hit.
	if *writes < 1 {
		if !*jsonOut {
			fmt.Printf("preloading %d keys…\n", *keyspace)
		}
		pipe := rdb.Pipeline()
		for k := 0; k < *keyspace; k++ {
			pipe.Set(ctx, key(k), values[k%len(values)], 0)
			if k%100 == 99 {
				if _, err := pipe.Exec(ctx); err != nil {
					fmt.Fprintln(os.Stderr, "preload:", err)
					os.Exit(1)
				}
			}
		}
		pipe.Exec(ctx)
	}

	var next atomic.Int64
	var failed atomic.Int64
	setLat := make([][]time.Duration, *clients)
	getLat := make([][]time.Duration, *clients)

	start := time.Now()
	var wg sync.WaitGroup
	for c := 0; c < *clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(c), 42))
			for next.Add(1) <= int64(*total) {
				k := key(r.IntN(*keyspace))
				t0 := time.Now()
				var err error
				isSet := r.Float64() < *writes
				if isSet {
					err = rdb.Set(ctx, k, values[r.IntN(len(values))], 0).Err()
				} else {
					err = rdb.Get(ctx, k).Err()
					if err == redis.Nil {
						err = nil
					}
				}
				d := time.Since(t0)
				if err != nil {
					failed.Add(1)
					continue
				}
				if isSet {
					setLat[c] = append(setLat[c], d)
				} else {
					getLat[c] = append(getLat[c], d)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	sets, gets := slices.Concat(setLat...), slices.Concat(getLat...)
	if *jsonOut {
		out := map[string]any{"value_bytes": avgSize, "clients": *clients, "writes": *writes, "seconds": elapsed.Seconds()}
		for name, lat := range map[string][]time.Duration{"set": sets, "get": gets} {
			if s := summarize(lat, elapsed); s != nil {
				out[name] = s
			}
		}
		json.NewEncoder(os.Stdout).Encode(out)
	} else {
		fmt.Printf("%d clients, %d requests, value ≈ %d bytes, %.0f%% writes, %.2fs\n",
			*clients, *total, avgSize, *writes*100, elapsed.Seconds())
		report("SET", sets, elapsed, avgSize)
		report("GET", gets, elapsed, avgSize)
	}
	if n := failed.Load(); n > 0 {
		fmt.Printf("FAILED requests: %d\n", n)
		os.Exit(1)
	}
}

func key(i int) string { return fmt.Sprintf("layout:user:%06d", i) }

// summarize returns throughput and latency percentiles (in ms) for JSON output.
func summarize(lat []time.Duration, elapsed time.Duration) map[string]float64 {
	if len(lat) == 0 {
		return nil
	}
	slices.Sort(lat)
	ms := func(p float64) float64 {
		return float64(lat[min(len(lat)-1, int(float64(len(lat))*p))].Microseconds()) / 1000
	}
	return map[string]float64{
		"ops": float64(len(lat)) / elapsed.Seconds(),
		"p50": ms(0.50), "p99": ms(0.99), "p999": ms(0.999), "max": ms(1),
	}
}

func report(name string, lat []time.Duration, elapsed time.Duration, size int) {
	if len(lat) == 0 {
		return
	}
	slices.Sort(lat)
	pct := func(p float64) string {
		d := lat[min(len(lat)-1, int(float64(len(lat))*p))]
		return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000)
	}
	rate := float64(len(lat)) / elapsed.Seconds()
	fmt.Printf("%s: %8.0f ops/s  %7.1f MB/s  p50=%s  p99=%s  p99.9=%s  max=%s\n",
		name, rate, rate*float64(size)/1e6, pct(0.50), pct(0.99), pct(0.999), pct(1))
}
