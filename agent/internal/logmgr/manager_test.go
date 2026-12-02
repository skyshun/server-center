package logmgr

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"server-center/agent/internal/procmgr"
	"server-center/pkg/processdriver/mock"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

func TestLogManagerStartStopAndQuota(t *testing.T) {
	tmp := t.TempDir()
	mockDrv, err := mock.New(mock.Options{
		LogDir:      filepath.Join(tmp, "logs"),
		ConfDir:     filepath.Join(tmp, "conf.d"),
		LogInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("mock.New: %v", err)
	}
	defer mockDrv.Close()

	pm := procmgr.New(mockDrv)
	lm := New(Options{
		MaxStreams:    2,
		IdleTTL:       5 * time.Second,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  15 * time.Millisecond,
		Resolver:      pm,
	})
	defer lm.StopAll()

	batchCh := make(chan *scv1.LogBatch, 32)
	sink := func(b *scv1.LogBatch) {
		select {
		case batchCh <- b:
		default:
		}
	}

	ctx := context.Background()
	res := lm.ExecuteCommand(ctx, "node-1", &scv1.CommandRequest{
		CommandId: "log-start-1",
		Action:    scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START,
		Target: &scv1.CommandRequest_LogTarget{
			LogTarget: &scv1.LogTailTarget{
				StreamId:    "stream-1",
				Driver:      "mock",
				ProgramName: "order-worker:order-worker_00",
				StreamType:  "stdout",
				TailLines:   10,
			},
		},
	}, sink)
	if res.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
		t.Fatalf("start stream-1 failed: %+v", res)
	}
	if lm.ActiveCount() != 1 {
		t.Fatalf("expected 1 active stream, got %d", lm.ActiveCount())
	}

	// Wait for at least one LogBatch from mock process
	select {
	case b := <-batchCh:
		if b.StreamId != "stream-1" || b.NodeId != "node-1" || len(b.Lines) == 0 {
			t.Fatalf("unexpected log batch: %+v", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for LogBatch")
	}

	// Direct file stream #2 fills MaxStreams=2
	rawFile := filepath.Join(tmp, "direct.log")
	_ = os.WriteFile(rawFile, []byte("direct-line\n"), 0o644)
	if err := lm.StartStream(ctx, "node-1", &scv1.LogTailTarget{
		StreamId:  "stream-2",
		Driver:    "file",
		LogPath:   rawFile,
		TailLines: 5,
	}, sink); err != nil {
		t.Fatalf("start stream-2 failed: %v", err)
	}

	// Stream #3 must be rejected with ErrStreamLimitReached
	err = lm.StartStream(ctx, "node-1", &scv1.LogTailTarget{
		StreamId:  "stream-3",
		Driver:    "file",
		LogPath:   rawFile,
		TailLines: 5,
	}, sink)
	if !errors.Is(err, ErrStreamLimitReached) {
		t.Fatalf("expected ErrStreamLimitReached, got %v", err)
	}

	// Stop stream-1 via CommandRequest
	stopRes := lm.ExecuteCommand(ctx, "node-1", &scv1.CommandRequest{
		CommandId: "log-stop-1",
		Action:    scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_STOP,
		Target: &scv1.CommandRequest_LogTarget{
			LogTarget: &scv1.LogTailTarget{StreamId: "stream-1"},
		},
	}, sink)
	if stopRes.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
		t.Fatalf("stop stream-1 failed: %+v", stopRes)
	}
	if lm.ActiveCount() != 1 {
		t.Fatalf("expected 1 active stream after stop, got %d", lm.ActiveCount())
	}

	lm.StopAll()
	if lm.ActiveCount() != 0 {
		t.Fatalf("expected 0 active streams after StopAll, got %d", lm.ActiveCount())
	}
}
