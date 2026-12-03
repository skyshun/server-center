package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"server-center/center/internal/model"
)

func TestStoreSQLiteNodesTokensAndCASConvergence(t *testing.T) {
	ctx := context.Background()
	st, err := Open("sqlite", filepath.Join(t.TempDir(), "center.db"))
	if err != nil {
		t.Fatalf("store.Open sqlite failed: %v", err)
	}
	defer st.Close()

	if err := st.SeedDefaults(ctx, "admin", "secret123", "bt_initial_token"); err != nil {
		t.Fatalf("SeedDefaults failed: %v", err)
	}
	// Idempotent second call when users already exist must not create duplicate users.
	if err := st.SeedDefaults(ctx, "other-admin", "secret123", ""); err != nil {
		t.Fatalf("second SeedDefaults failed: %v", err)
	}
	if _, err := st.GetUserByUsername(ctx, "other-admin"); err == nil {
		t.Fatalf("SeedDefaults must not create new default admin when users table is non-empty")
	}

	// Bootstrap token validation & max_uses enforcement
	tok, err := st.CreateBootstrapToken(ctx, "one-shot", "bt_oneshot_xyz", map[string]string{"env": "prod"}, 1, nil, "admin")
	if err != nil || tok.MaxUses != 1 {
		t.Fatalf("CreateBootstrapToken failed: %+v err=%v", tok, err)
	}
	consumed, err := st.ValidateAndConsumeBootstrapToken(ctx, "bt_oneshot_xyz")
	if err != nil || consumed.UsedCount != 1 || consumed.DefaultLabels["env"] != "prod" {
		t.Fatalf("ValidateAndConsumeBootstrapToken #1 failed: %+v err=%v", consumed, err)
	}
	if _, err := st.ValidateAndConsumeBootstrapToken(ctx, "bt_oneshot_xyz"); err == nil {
		t.Fatalf("expected 2nd use of max_uses=1 token to fail")
	}

	// Node upsert, stale sweep to OFFLINE
	nowMs := time.Now().UnixMilli()
	oldMs := nowMs - 60_000
	if err := st.UpsertNode(ctx, &model.Node{
		ID:              "node-1",
		Name:            "web-01",
		Hostname:        "web-01",
		PrimaryIP:       "10.0.0.1",
		IPAddrsJSON:     `["10.0.0.1"]`,
		LabelsJSON:      `{"env":"prod"}`,
		OSInfoJSON:      `{"os":"linux"}`,
		DriversJSON:     `["supervisor"]`,
		AgentVersion:    "v1.0.0",
		SecretHash:      "hash1",
		Status:          model.NodeStatusOnline,
		LastHeartbeatAt: oldMs,
	}); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}

	stale, err := st.MarkStaleNodesOffline(ctx, nowMs-30_000)
	if err != nil || len(stale) != 1 || stale[0].ID != "node-1" || stale[0].Status != model.NodeStatusOffline {
		t.Fatalf("expected node-1 swept OFFLINE, got stale=%+v err=%v", stale, err)
	}

	// Async task + strict CAS state convergence (terminal state cannot regress)
	task := &model.AsyncTask{
		TaskID:     "task-1",
		Action:     "PROC_RESTART",
		Title:      "Restart workers",
		OperatorID: "admin",
		TotalCount: 2,
		Status:     model.TaskStatusPending,
	}
	items := []model.AsyncTaskItem{
		{CommandID: "cmd-1", TaskID: "task-1", NodeID: "node-1", TargetName: "worker", Status: model.TaskStatusPending},
		{CommandID: "cmd-2", TaskID: "task-1", NodeID: "node-2", TargetName: "worker", Status: model.TaskStatusPending},
	}
	if err := st.CreateAsyncTask(ctx, task, items); err != nil {
		t.Fatalf("CreateAsyncTask failed: %v", err)
	}

	// cmd-1: PENDING -> RUNNING -> SUCCEEDED
	p, _, changed, err := st.UpdateTaskItemCAS(ctx, "cmd-1", model.TaskStatusRunning, 0, "running", "")
	if err != nil || !changed || p.Status != model.TaskStatusRunning {
		t.Fatalf("PENDING->RUNNING failed: p=%+v changed=%v err=%v", p, changed, err)
	}
	p, _, changed, err = st.UpdateTaskItemCAS(ctx, "cmd-1", model.TaskStatusSucceeded, 0, "ok", "done")
	if err != nil || !changed || p.SuccessCount != 1 || p.Status != model.TaskStatusRunning {
		t.Fatalf("RUNNING->SUCCEEDED failed: p=%+v changed=%v err=%v", p, changed, err)
	}

	// Delayed duplicate RUNNING packet MUST NOT regress SUCCEEDED!
	_, itemAfter, changed, err := st.UpdateTaskItemCAS(ctx, "cmd-1", model.TaskStatusRunning, 0, "late ack", "")
	if err != nil || changed || itemAfter.Status != model.TaskStatusSucceeded {
		t.Fatalf("expected CAS to block terminal regression, got changed=%v status=%s err=%v", changed, itemAfter.Status, err)
	}

	// cmd-2: PENDING -> FAILED -> parent becomes PARTIAL_FAILED
	p, _, changed, err = st.UpdateTaskItemCAS(ctx, "cmd-2", model.TaskStatusFailed, 1, "node offline", "")
	if err != nil || !changed || p.Status != model.TaskStatusPartialFailed || p.FailedCount != 1 || p.FinishedAt == nil {
		t.Fatalf("expected parent PARTIAL_FAILED, got p=%+v changed=%v err=%v", p, changed, err)
	}
}
