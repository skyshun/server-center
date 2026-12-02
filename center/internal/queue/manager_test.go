package queue

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
	"server-center/pkg/decoder"
	"server-center/pkg/queuedriver"
)

// fakeDriver is an in-memory QueueDriver for testing QueueManager orchestration, decoding, alerts, and async purge.
type fakeDriver struct {
	mu           sync.Mutex
	stats        []queuedriver.QueueStats
	ready        map[string][]queuedriver.RawMessage
	delayed      map[string][]queuedriver.RawMessage
	dlq          map[string][]queuedriver.RawMessage
	closed       bool
	pingErr      error
	replayedArgs []string
}

func (f *fakeDriver) Type() string { return "redis" }
func (f *fakeDriver) Ping(_ context.Context) error {
	return f.pingErr
}
func (f *fakeDriver) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}
func (f *fakeDriver) ListQueueStats(_ context.Context, _ string) ([]queuedriver.QueueStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]queuedriver.QueueStats(nil), f.stats...), nil
}
func (f *fakeDriver) PeekReady(_ context.Context, q string, _, _ int64) ([]queuedriver.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]queuedriver.RawMessage(nil), f.ready[q]...), nil
}
func (f *fakeDriver) PeekDelayed(_ context.Context, q string, _, _ int64) ([]queuedriver.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]queuedriver.RawMessage(nil), f.delayed[q]...), nil
}
func (f *fakeDriver) PeekDeadLetters(_ context.Context, q string, _, _ int64) ([]queuedriver.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]queuedriver.RawMessage(nil), f.dlq[q]...), nil
}
func (f *fakeDriver) ReplayDeadLetters(_ context.Context, dlq, target string, msgIDs []string, _ int) (queuedriver.ReplayResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replayedArgs = append([]string{dlq, target}, msgIDs...)
	replayed := 0
	var rem []queuedriver.RawMessage
	want := map[string]bool{}
	for _, id := range msgIDs {
		want[id] = true
	}
	for _, m := range f.dlq[dlq] {
		if len(want) == 0 || want[m.ID] {
			f.ready[target] = append(f.ready[target], m)
			replayed++
		} else {
			rem = append(rem, m)
		}
	}
	f.dlq[dlq] = rem
	req := len(msgIDs)
	if req == 0 {
		req = replayed
	}
	return queuedriver.ReplayResult{Requested: req, Replayed: replayed, Skipped: req - replayed}, nil
}
func (f *fakeDriver) DeleteDeadLetters(_ context.Context, dlq string, msgIDs []string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	want := map[string]bool{}
	for _, id := range msgIDs {
		want[id] = true
	}
	deleted := 0
	var rem []queuedriver.RawMessage
	for _, m := range f.dlq[dlq] {
		if want[m.ID] {
			deleted++
		} else {
			rem = append(rem, m)
		}
	}
	f.dlq[dlq] = rem
	return deleted, nil
}
func (f *fakeDriver) PurgeQueue(_ context.Context, q string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := int64(len(f.ready[q]))
	delete(f.ready, q)
	return n, nil
}

type fakeBacklogAlert struct {
	mu    sync.Mutex
	calls []struct {
		queue string
		depth int64
	}
}

func (a *fakeBacklogAlert) EvaluateQueueBacklog(_ context.Context, queueName string, depth int64, _ map[string]string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, struct {
		queue string
		depth int64
	}{queue: queueName, depth: depth})
}

func TestMaskAndMergeDSN(t *testing.T) {
	masked := MaskDSN("redis://ops:superSecret@10.0.0.5:6379/3")
	if strings.Contains(masked, "superSecret") {
		t.Fatalf("MaskDSN leaked secret: %s", masked)
	}
	if masked != "redis://ops:******@10.0.0.5:6379/3" {
		t.Fatalf("unexpected masked DSN: %s", masked)
	}

	// Updating host while keeping password masked preserves original password.
	merged := MergeMaskedDSN("redis://ops:******@10.0.0.9:6379/4", "redis://ops:superSecret@10.0.0.5:6379/3")
	if merged != "redis://ops:superSecret@10.0.0.9:6379/4" {
		t.Fatalf("MergeMaskedDSN failed to preserve password: %s", merged)
	}
}

func TestQueueManagerLifecycleDecodeAlertsAndAsyncPurge(t *testing.T) {
	st, err := store.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	hub := eventhub.New(32)
	evCh, cancelSub := hub.Subscribe()
	defer cancelSub()

	ctx := context.Background()
	phpPayload := `O:16:"App\Jobs\Payment":1:{s:7:"orderId";i:42;}`
	gzBytes, _ := decoder.NewGzipDecoder(0).Encode(ctx, []byte(phpPayload))
	b64Bytes, _ := decoder.NewBase64Decoder().Encode(ctx, gzBytes)

	drv := &fakeDriver{
		stats: []queuedriver.QueueStats{
			{
				QueueName:       "laravel:queues:orders",
				Layout:          queuedriver.LayoutLaravelRedis,
				ReadyCount:      1500,
				DelayedCount:    4,
				DeadLetterCount: 2,
				DelayedKey:      "laravel:queues:orders:delayed",
				DeadLetterKey:   "laravel:queues:orders:failed",
			},
		},
		ready: map[string][]queuedriver.RawMessage{
			"laravel:queues:orders": {
				{ID: "m1", Queue: "laravel:queues:orders", Payload: b64Bytes},
				{ID: "m2", Queue: "laravel:queues:orders", Payload: []byte("not-valid-base64!!!")},
			},
		},
		dlq: map[string][]queuedriver.RawMessage{
			"laravel:queues:orders:failed": {
				{ID: "dlq-1", Queue: "laravel:queues:orders:failed", Payload: b64Bytes},
				{ID: "dlq-2", Queue: "laravel:queues:orders:failed", Payload: b64Bytes},
			},
		},
	}

	alertSpy := &fakeBacklogAlert{}
	mgr := NewManager(Options{
		Store:       st,
		Hub:         hub,
		MasterKey:   "unit-test-master-key",
		AlertEngine: alertSpy,
		DriverFactory: func(_ *model.QueueConnection, plainDSN string) (queuedriver.QueueDriver, error) {
			if !strings.Contains(plainDSN, "topsecret") {
				t.Fatalf("expected decrypted DSN, got %q", plainDSN)
			}
			return drv, nil
		},
	})
	defer mgr.Close()

	encDSN, err := mgr.EncryptDSN("redis://:topsecret@127.0.0.1:6379/0")
	if err != nil {
		t.Fatalf("EncryptDSN failed: %v", err)
	}
	conn := &model.QueueConnection{
		Name:            "prod-redis",
		Driver:          model.QueueDriverRedis,
		EncryptedDSN:    encDSN,
		DefaultDecoders: []string{"json_pretty"},
	}
	if err := st.CreateQueueConnection(ctx, conn); err != nil {
		t.Fatalf("CreateQueueConnection failed: %v", err)
	}
	pipe := &model.QueuePipeline{
		ConnectionID:    conn.ID,
		QueuePattern:    "laravel:queues:order*",
		QueueLayout:     queuedriver.LayoutLaravelRedis,
		DLQName:         "laravel:queues:orders:failed",
		DelayedZSetName: "laravel:queues:orders:delayed",
		DecoderChain:    []string{"base64", "gzip", "php_serialize", "json_pretty"},
	}
	if err := st.CreateQueuePipeline(ctx, pipe); err != nil {
		t.Fatalf("CreateQueuePipeline failed: %v", err)
	}

	// 1. Ping & ListQueueStats + AlertEngine hook.
	if err := mgr.PingConnection(ctx, conn.ID); err != nil {
		t.Fatalf("PingConnection failed: %v", err)
	}
	stats, err := mgr.ListQueueStats(ctx, conn.ID, "*")
	if err != nil || len(stats) != 1 {
		t.Fatalf("ListQueueStats failed: err=%v stats=%+v", err, stats)
	}
	if stats[0].PipelineID != pipe.ID || len(stats[0].DecoderChain) != 4 {
		t.Fatalf("expected matched pipeline enrichment, got %+v", stats[0])
	}
	if len(alertSpy.calls) != 1 || alertSpy.calls[0].depth != 1500 {
		t.Fatalf("expected QUEUE_BACKLOG alert evaluation, got %+v", alertSpy.calls)
	}

	// 2. PeekMessages with matched pipeline: msg1 decodes cleanly, msg2 attaches DecodeError with safe fallback.
	peek, err := mgr.PeekMessages(ctx, PeekRequest{
		ConnectionID: conn.ID,
		QueueName:    "laravel:queues:orders",
		Kind:         "ready",
		Limit:        10,
	})
	if err != nil || len(peek.Items) != 2 {
		t.Fatalf("PeekMessages failed: err=%v peek=%+v", err, peek)
	}
	if peek.Items[0].DecodeError != "" || peek.Items[0].Decoded == nil || !strings.Contains(peek.Items[0].Decoded.Formatted, `"orderId": 42`) {
		t.Fatalf("expected decoded PHP JSON for item 0, got %+v", peek.Items[0])
	}
	if peek.Items[1].DecodeError == "" || peek.Items[1].Decoded == nil {
		t.Fatalf("expected graceful decode_error + fallback for malformed item 1, got %+v", peek.Items[1])
	}

	// 3. Peek DLQ using base queue name resolves DLQName automatically from pipeline.
	dlqPeek, err := mgr.PeekMessages(ctx, PeekRequest{
		ConnectionID: conn.ID,
		QueueName:    "laravel:queues:orders",
		Kind:         "dlq",
	})
	if err != nil || dlqPeek.ResolvedKey != "laravel:queues:orders:failed" || len(dlqPeek.Items) != 2 {
		t.Fatalf("DLQ peek resolution failed: err=%v res=%+v", err, dlqPeek)
	}

	// 4. Replay & Delete DLQ.
	rep, err := mgr.ReplayDeadLetters(ctx, conn.ID, "laravel:queues:orders:failed", "laravel:queues:orders", []string{"dlq-1"}, 10)
	if err != nil || rep.Replayed != 1 {
		t.Fatalf("ReplayDeadLetters failed: err=%v rep=%+v", err, rep)
	}
	del, err := mgr.DeleteDeadLetters(ctx, conn.ID, "laravel:queues:orders:failed", []string{"dlq-2"})
	if err != nil || del != 1 {
		t.Fatalf("DeleteDeadLetters failed: err=%v del=%d", err, del)
	}

	// 5. PurgeQueueAsync creates AsyncTask and emits task.completed via SSE.
	task, err := mgr.PurgeQueueAsync(ctx, conn.ID, "laravel:queues:orders", "admin")
	if err != nil || task.Action != "QUEUE_PURGE" {
		t.Fatalf("PurgeQueueAsync failed: err=%v task=%+v", err, task)
	}

	deadline := time.After(3 * time.Second)
	completed := false
	for !completed {
		select {
		case ev := <-evCh:
			if ev.Type == "task.completed" {
				completed = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for async QUEUE_PURGE task.completed SSE event")
		}
	}

	persisted, err := st.GetAsyncTask(ctx, task.TaskID)
	if err != nil || persisted.Status != model.TaskStatusSucceeded {
		t.Fatalf("expected persisted QUEUE_PURGE task SUCCEEDED, got err=%v task=%+v", err, persisted)
	}
}
