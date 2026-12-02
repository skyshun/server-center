package boltstore

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	scv1 "server-center/proto/gen/go/servercenter/v1"
)

func TestIdentityAndCronSnapshotRoundTrip(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sub", "agent.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	// Empty initially
	id, err := st.GetIdentity()
	if err != nil || id.NodeID != "" {
		t.Fatalf("expected empty identity, got %+v err=%v", id, err)
	}

	want := NodeIdentity{NodeID: "node-hz-01", NodeSecret: "sec_abc123"}
	if err := st.SaveIdentity(want); err != nil {
		t.Fatalf("SaveIdentity failed: %v", err)
	}
	got, err := st.GetIdentity()
	if err != nil || got != want {
		t.Fatalf("GetIdentity mismatch: got=%+v want=%+v err=%v", got, want, err)
	}

	// Cron snapshot alignment
	jobs := []*scv1.CronJobSpec{
		{JobId: 10, Name: "sync-orders", CronExpr: "0 */5 * * * *", Command: "/bin/sync", Enabled: true},
		{JobId: 20, Name: "cleanup", CronExpr: "0 0 3 * * *", Command: "/bin/clean", Enabled: true},
	}
	if err := st.SaveCronSnapshot(7, jobs); err != nil {
		t.Fatalf("SaveCronSnapshot failed: %v", err)
	}
	ver, loaded, err := st.LoadCronSnapshot()
	if err != nil || ver != 7 || len(loaded) != 2 {
		t.Fatalf("LoadCronSnapshot mismatch: ver=%d len=%d err=%v", ver, len(loaded), err)
	}

	// Overwrite with smaller snapshot removes stale jobs
	if err := st.SaveCronSnapshot(8, jobs[:1]); err != nil {
		t.Fatalf("SaveCronSnapshot v8 failed: %v", err)
	}
	ver, loaded, err = st.LoadCronSnapshot()
	if err != nil || ver != 8 || len(loaded) != 1 || loaded[0].JobId != 10 {
		t.Fatalf("expected aligned v8 snapshot, got ver=%d len=%d err=%v", ver, len(loaded), err)
	}
}

func TestCommandIdempotencyAndTTL(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	// First claim succeeds
	existing, claimed, err := st.TryBeginCommand("cmd-001", time.Hour)
	if err != nil || !claimed || existing != nil {
		t.Fatalf("first TryBeginCommand failed: existing=%+v claimed=%v err=%v", existing, claimed, err)
	}

	// Second claim while RUNNING is rejected and returns existing RUNNING record
	existing, claimed, err = st.TryBeginCommand("cmd-001", time.Hour)
	if err != nil || claimed || existing == nil || existing.Status != scv1.CommandStatus_COMMAND_STATUS_RUNNING {
		t.Fatalf("duplicate RUNNING claim should be blocked: existing=%+v claimed=%v err=%v", existing, claimed, err)
	}

	// Complete command and verify cached result is returned on retry
	wantRes := &scv1.CommandResult{
		CommandId: "cmd-001",
		TaskId:    "task-9",
		Status:    scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED,
		Output:    "restarted ok",
	}
	if err := st.CompleteCommand("cmd-001", wantRes, time.Hour); err != nil {
		t.Fatalf("CompleteCommand failed: %v", err)
	}

	existing, claimed, err = st.TryBeginCommand("cmd-001", time.Hour)
	if err != nil || claimed || existing == nil || existing.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
		t.Fatalf("completed command retry should return cached record: existing=%+v claimed=%v err=%v", existing, claimed, err)
	}
	decoded, err := existing.DecodeResult()
	if err != nil || decoded == nil || decoded.Output != "restarted ok" {
		t.Fatalf("DecodeResult mismatch: decoded=%+v err=%v", decoded, err)
	}

	// Cleanup expired records
	if _, _, err := st.TryBeginCommand("cmd-short", 10*time.Millisecond); err != nil {
		t.Fatalf("short ttl claim failed: %v", err)
	}
	deleted, err := st.CleanupExpiredCommands(time.Now().Add(time.Second))
	if err != nil || deleted != 1 {
		t.Fatalf("expected 1 expired command cleaned, got deleted=%d err=%v", deleted, err)
	}
	rec, err := st.GetCommand("cmd-short")
	if err != nil || rec != nil {
		t.Fatalf("expected cmd-short removed, got %+v err=%v", rec, err)
	}
}

func TestPendingRunsCapAndAckDelete(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()
	st.maxPendingRuns = 5

	for i := 1; i <= 8; i++ {
		err := st.PutPendingRun(&scv1.CronExecutionReport{
			RunUuid:     fmt.Sprintf("run-%02d", i),
			JobId:       1,
			StartedAtMs: int64(1000 + i),
			Status:      "SUCCEEDED",
		})
		if err != nil {
			t.Fatalf("PutPendingRun %d failed: %v", i, err)
		}
	}

	list, err := st.ListPendingRuns(10)
	if err != nil {
		t.Fatalf("ListPendingRuns failed: %v", err)
	}
	if len(list) != 5 {
		t.Fatalf("expected capped 5 pending runs, got %d", len(list))
	}
	if list[0].RunUuid != "run-04" || list[4].RunUuid != "run-08" {
		t.Fatalf("expected oldest runs evicted, got first=%s last=%s", list[0].RunUuid, list[4].RunUuid)
	}

	if err := st.DeletePendingRuns([]string{"run-04", "run-06"}); err != nil {
		t.Fatalf("DeletePendingRuns failed: %v", err)
	}
	after, err := st.ListPendingRuns(10)
	if err != nil || len(after) != 3 {
		t.Fatalf("expected 3 remaining runs, got %d err=%v", len(after), err)
	}
}
