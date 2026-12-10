package store

import (
	"slices"
	"sync"
	"time"
)

// latencyRing keeps the most recent durations (here: how long each batch
// commit took) so INFO can report percentiles. Old samples are overwritten,
// so the numbers always describe recent behaviour.
type latencyRing struct {
	mu      sync.Mutex
	samples [8192]time.Duration
	next    int
	full    bool
}

func (r *latencyRing) add(d time.Duration) {
	r.mu.Lock()
	r.samples[r.next] = d
	r.next++
	if r.next == len(r.samples) {
		r.next, r.full = 0, true
	}
	r.mu.Unlock()
}

// snapshot returns a copy of the stored samples, in no particular order.
func (r *latencyRing) snapshot() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.full {
		return slices.Clone(r.samples[:])
	}
	return slices.Clone(r.samples[:r.next])
}

// Percentiles summarises a set of durations.
type Percentiles struct {
	P50, P99, Max time.Duration
}

func percentiles(samples []time.Duration) Percentiles {
	if len(samples) == 0 {
		return Percentiles{}
	}
	slices.Sort(samples)
	at := func(p float64) time.Duration {
		return samples[min(len(samples)-1, int(float64(len(samples))*p))]
	}
	return Percentiles{P50: at(0.50), P99: at(0.99), Max: samples[len(samples)-1]}
}
