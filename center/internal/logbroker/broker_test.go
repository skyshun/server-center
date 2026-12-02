package logbroker

import (
	"context"
	"sync"
	"testing"
	"time"

	scv1 "server-center/proto/gen/go/servercenter/v1"
)

type recordingSender struct {
	mu       sync.Mutex
	commands []*scv1.CommandRequest
}

func (r *recordingSender) SendCommand(_ string, req *scv1.CommandRequest) error {
	r.mu.Lock()
	r.commands = append(r.commands, req)
	r.mu.Unlock()
	return nil
}

func (r *recordingSender) count(action scv1.CommandAction) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.commands {
		if c.Action == action {
			n++
		}
	}
	return n
}

func (r *recordingSender) lastStreamID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := len(r.commands) - 1; i >= 0; i-- {
		if lt := r.commands[i].GetLogTarget(); lt != nil && lt.StreamId != "" {
			return lt.StreamId
		}
	}
	return ""
}

func TestLogBrokerRefCountingAndFanOut(t *testing.T) {
	sender := &recordingSender{}
	broker := New(sender, 64)

	target := Target{
		NodeID:      "node-1",
		Driver:      "supervisor",
		ProgramName: "order-worker:order-worker_00",
		StreamType:  "stdout",
		TailLines:   100,
	}

	// First subscriber triggers START_TAIL
	ch1, unsub1, err := broker.Subscribe(context.Background(), target)
	if err != nil {
		t.Fatalf("Subscribe #1 failed: %v", err)
	}
	if sender.count(scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START) != 1 {
		t.Fatalf("expected exactly 1 START_TAIL command")
	}
	streamID := sender.lastStreamID()

	// Second subscriber for identical source reuses existing stream (NO second START_TAIL!)
	ch2, unsub2, err := broker.Subscribe(context.Background(), target)
	if err != nil {
		t.Fatalf("Subscribe #2 failed: %v", err)
	}
	if sender.count(scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START) != 1 {
		t.Fatalf("expected ref-counted reuse with still 1 START_TAIL command")
	}
	if broker.ActiveStreamCount() != 1 {
		t.Fatalf("expected 1 active upstream stream, got %d", broker.ActiveStreamCount())
	}

	// PublishBatch fans out to both subscribers
	broker.PublishBatch(&scv1.LogBatch{
		StreamId: streamID,
		NodeId:   "node-1",
		Seq:      1,
		Lines:    []string{"hello log"},
	})

	for idx, ch := range []<-chan *scv1.LogBatch{ch1, ch2} {
		select {
		case b := <-ch:
			if len(b.Lines) != 1 || b.Lines[0] != "hello log" {
				t.Fatalf("sub #%d received unexpected batch: %+v", idx+1, b)
			}
		case <-time.After(time.Second):
			t.Fatalf("sub #%d timed out", idx+1)
		}
	}

	// First unsubscribe keeps stream alive (refCount 2 -> 1, NO STOP_TAIL yet)
	unsub1()
	if sender.count(scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_STOP) != 0 {
		t.Fatalf("expected 0 STOP_TAIL while 1 subscriber still attached")
	}

	// Last unsubscribe triggers STOP_TAIL (refCount 1 -> 0)
	unsub2()
	if sender.count(scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_STOP) != 1 {
		t.Fatalf("expected 1 STOP_TAIL after last subscriber left")
	}
	if broker.ActiveStreamCount() != 0 {
		t.Fatalf("expected 0 active streams after all unsubscribed")
	}
}
