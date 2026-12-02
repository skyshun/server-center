package eventhub

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultSubscriberChanSize bounds per-client SSE buffer to 64 events so slow browsers never stall fan-out.
const DefaultSubscriberChanSize = 64

// Event represents a single multiplexed Server-Sent Event pushed to connected Web Consoles.
type Event struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	TimestampMs int64  `json:"timestamp_ms"`
	Data        any    `json:"data"`
}

// Hub is the global single-connection SSE fan-out multiplexer for heartbeats, task progress, and alerts.
type Hub struct {
	mu       sync.RWMutex
	subs     map[uint64]chan Event
	nextSub  atomic.Uint64
	eventSeq atomic.Uint64
	chanSize int
}

// New creates a new EventHub with the given per-subscriber channel size (defaults to 64).
func New(chanSize int) *Hub {
	if chanSize <= 0 {
		chanSize = DefaultSubscriberChanSize
	}
	return &Hub{
		subs:     make(map[uint64]chan Event),
		chanSize: chanSize,
	}
}

// Subscribe registers a new SSE listener and returns its event channel and an idempotent unsubscribe func.
func (h *Hub) Subscribe() (<-chan Event, func()) {
	id := h.nextSub.Add(1)
	ch := make(chan Event, h.chanSize)

	h.mu.Lock()
	h.subs[id] = ch
	h.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			h.mu.Lock()
			if cur, ok := h.subs[id]; ok {
				delete(h.subs, id)
				close(cur)
			}
			h.mu.Unlock()
		})
	}
	return ch, unsub
}

// Publish broadcasts an event to all subscribers without blocking.
// If a slow subscriber's buffer is full, its oldest buffered event is evicted to keep the freshest state.
func (h *Hub) Publish(eventType string, data any) {
	seq := h.eventSeq.Add(1)
	ev := Event{
		ID:          fmt.Sprintf("%d", seq),
		Type:        eventType,
		TimestampMs: time.Now().UnixMilli(),
		Data:        data,
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	for _, ch := range h.subs {
		select {
		case ch <- ev:
			continue
		default:
		}
		// Slow subscriber: drop one oldest frame and enqueue latest.
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- ev:
		default:
		}
	}
}

// SubscriberCount returns the current number of active SSE subscribers.
func (h *Hub) SubscriberCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs)
}
