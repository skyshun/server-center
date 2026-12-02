package client

import (
	"math"
	"math/rand/v2"
	"sync"
	"time"
)

const (
	DefaultBackoffBase = 1 * time.Second
	DefaultBackoffMax  = 60 * time.Second
	DefaultStableReset = 30 * time.Second
)

// Backoff implements exponential backoff with +/-20% jitter:
//
//	sleep = min(max, base * 2^attempt) * (0.8 + rand(0, 0.4))
type Backoff struct {
	mu      sync.Mutex
	base    time.Duration
	max     time.Duration
	attempt int
	randFn  func() float64
}

// NewBackoff creates a Backoff instance with base (default 1s) and max (default 60s).
func NewBackoff(base, maxDur time.Duration) *Backoff {
	if base <= 0 {
		base = DefaultBackoffBase
	}
	if maxDur <= 0 {
		maxDur = DefaultBackoffMax
	}
	if maxDur < base {
		maxDur = base
	}
	return &Backoff{
		base:   base,
		max:    maxDur,
		randFn: rand.Float64,
	}
}

// Next computes the next jittered sleep duration and increments the attempt counter.
func (b *Backoff) Next() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	exp := math.Pow(2, float64(min(b.attempt, 30)))
	raw := float64(b.base) * exp
	if raw > float64(b.max) {
		raw = float64(b.max)
	}
	b.attempt++

	jitterFactor := 0.8 + b.randFn()*0.4
	dur := time.Duration(raw * jitterFactor)
	if dur <= 0 {
		return time.Millisecond
	}
	return dur
}

// Reset resets the reconnect attempt counter back to 0 (called after stable connection >= 30s).
func (b *Backoff) Reset() {
	b.mu.Lock()
	b.attempt = 0
	b.mu.Unlock()
}

// Attempt returns the current attempt count.
func (b *Backoff) Attempt() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.attempt
}
