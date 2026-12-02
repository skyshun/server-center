package logtail

import (
	"context"
	"sync"
)

// RingBuffer is a bounded, non-blocking-push FIFO ring of log batches.
// When full, Push evicts the oldest batch (preserving the freshest logs) and
// accumulates the evicted line count so the next popped batch reports exact dropped_lines.
type RingBuffer struct {
	mu             sync.Mutex
	items          []Batch
	head           int
	tail           int
	count          int
	pendingDropped uint64
	pendingRotated bool
	totalDropped   uint64
	closed         bool
	notify         chan struct{}
	done           chan struct{}
}

// NewRingBuffer creates a RingBuffer with the given batch capacity (defaults to DefaultRingCapacity).
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = DefaultRingCapacity
	}
	return &RingBuffer{
		items:  make([]Batch, capacity),
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
}

// Cap returns the maximum batch capacity of the ring.
func (r *RingBuffer) Cap() int {
	return len(r.items)
}

// Len returns the current number of buffered batches.
func (r *RingBuffer) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.count
}

// TotalDropped returns the cumulative number of lines dropped due to ring overflow.
func (r *RingBuffer) TotalDropped() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.totalDropped
}

// Push enqueues batch without blocking. If the ring is full, the oldest batch is evicted
// and its line count (plus any carried dropped count) is preserved for the next delivered batch.
// Returns the number of newly evicted lines from this Push call.
func (r *RingBuffer) Push(b Batch) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return 0
	}

	var evictedLines uint64
	if r.count == len(r.items) {
		evicted := r.items[r.head]
		r.items[r.head] = Batch{}
		r.head = (r.head + 1) % len(r.items)
		r.count--

		evictedLines = uint64(len(evicted.Lines))
		r.pendingDropped += evictedLines + evicted.DroppedLines
		r.totalDropped += evictedLines
		if evicted.Rotated {
			r.pendingRotated = true
		}
	}

	r.items[r.tail] = b
	r.tail = (r.tail + 1) % len(r.items)
	r.count++

	select {
	case r.notify <- struct{}{}:
	default:
	}
	return evictedLines
}

// TryPop attempts to pop the oldest batch without blocking.
func (r *RingBuffer) TryPop() (Batch, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.popLocked()
}

// Pop waits until a batch is available, the ring is closed and drained, or ctx is canceled.
func (r *RingBuffer) Pop(ctx context.Context) (Batch, bool) {
	for {
		r.mu.Lock()
		if b, ok := r.popLocked(); ok {
			r.mu.Unlock()
			return b, true
		}
		if r.closed {
			r.mu.Unlock()
			return Batch{}, false
		}
		r.mu.Unlock()

		select {
		case <-ctx.Done():
			return Batch{}, false
		case <-r.notify:
		case <-r.done:
		}
	}
}

// Close marks the ring closed. Remaining buffered batches can still be drained via Pop/TryPop.
func (r *RingBuffer) Close() {
	r.mu.Lock()
	if !r.closed {
		r.closed = true
		close(r.done)
	}
	r.mu.Unlock()
}

func (r *RingBuffer) popLocked() (Batch, bool) {
	if r.count == 0 {
		return Batch{}, false
	}
	b := r.items[r.head]
	r.items[r.head] = Batch{}
	r.head = (r.head + 1) % len(r.items)
	r.count--

	if r.pendingDropped > 0 {
		b.DroppedLines += r.pendingDropped
		r.pendingDropped = 0
	}
	if r.pendingRotated {
		b.Rotated = true
		r.pendingRotated = false
	}
	return b, true
}
