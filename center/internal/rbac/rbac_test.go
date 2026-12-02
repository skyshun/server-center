package rbac_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"server-center/center/internal/alertengine"
	"server-center/center/internal/audit"
	"server-center/center/internal/auth"
	centercfg "server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/httpapi"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/rbac"
	"server-center/center/internal/scheduler"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
)

func openStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open("sqlite", filepath.Join(t.TempDir(), "rbac_audit.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func seedNode(t *testing.T, st *store.Store, id string, labels map[string]string) {
	t.Helper()
	err := st.UpsertNode(context.Background(), &model.Node{
		ID:              id,
		Name:            id,
		Hostname:        id,
		PrimaryIP:       "10.0.0.1",
		IPAddrsJSON:     `["10.0.0.1"]`,
		LabelsJSON:      model.MarshalJSONString(labels, "{}"),
		OSInfoJSON:      `{"os":"linux"}`,
		DriversJSON:     `["supervisor"]`,
		AgentVersion:    "test",
		SecretHash:      "h",
		Status:          model.NodeStatusOnline,
		LastHeartbeatAt: time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatalf("UpsertNode %s: %v", id, err)
	}
}

func TestTwoDimensionalRBACEnforcer(t *testing.T) {
	ctx := context.Background()
	st := openStore(t)
	if err := st.SeedDefaults(ctx, "admin", "admin123", "bt_rbac"); err != nil {
		t.Fatalf("SeedDefaults: %v", err)
	}
	seedNode(t, st, "node-prod", map[string]string{"env": "prod", "team": "order"})
	seedNode(t, st, "node-staging", map[string]string{"env": "staging", "team": "order"})

	// Create a staging-scoped ops role.
	stagingRole := &model.Role{
		Name:         "staging_ops",
		DisplayName:  "Staging Ops",
		Permissions:  []string{rbac.PermNodeRead, rbac.PermNodeWrite, rbac.PermProcessOperate, rbac.PermCronWrite},
		NodeSelector: map[string]string{"env": "staging"},
	}
	if err := st.CreateRole(ctx, stagingRole); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}

	hash, _ := auth.HashPassword("pass123")
	opsUser := &model.User{Username: "alice", DisplayName: "Alice", PasswordHash: hash, Role: "staging_ops", Status: "ACTIVE"}
	viewerUser := &model.User{Username: "bob", DisplayName: "Bob", PasswordHash: hash, Role: rbac.RoleViewer, Status: "ACTIVE"}
	_ = st.CreateUser(ctx, opsUser)
	_ = st.CreateUser(ctx, viewerUser)

	enforcer := rbac.New(st)

	aliceClaims := &auth.UserClaims{UserID: opsUser.ID, Username: "alice", Role: "staging_ops"}
	bobClaims := &auth.UserClaims{UserID: viewerUser.ID, Username: "bob", Role: rbac.RoleViewer}

	// Alice allowed on staging node, DENIED on prod node!
	if _, err := enforcer.AuthorizeNodes(ctx, aliceClaims, rbac.PermProcessOperate, []string{"node-staging"}); err != nil {
		t.Fatalf("expected alice allowed on staging node, got %v", err)
	}
	if _, err := enforcer.AuthorizeNodes(ctx, aliceClaims, rbac.PermProcessOperate, []string{"node-prod"}); !errors.Is(err, rbac.ErrNodeScopeDenied) {
		t.Fatalf("expected ErrNodeScopeDenied for alice on prod node, got %v", err)
	}

	// Alice cannot create cluster-wide BROADCAST cron job without env=staging label constraint!
	if _, err := enforcer.AuthorizeCronSelector(ctx, aliceClaims, rbac.PermCronWrite, model.CronNodeSelector{}); !errors.Is(err, rbac.ErrNodeScopeDenied) {
		t.Fatalf("expected ErrNodeScopeDenied for unscoped BROADCAST cron, got %v", err)
	}
	if _, err := enforcer.AuthorizeCronSelector(ctx, aliceClaims, rbac.PermCronWrite, model.CronNodeSelector{Labels: map[string]string{"env": "staging"}}); err != nil {
		t.Fatalf("expected alice allowed for env=staging cron selector, got %v", err)
	}

	// Bob (viewer) allowed read, DENIED write!
	if _, err := enforcer.Authorize(ctx, bobClaims, rbac.PermNodeRead); err != nil {
		t.Fatalf("expected viewer allowed node:read, got %v", err)
	}
	if _, err := enforcer.Authorize(ctx, bobClaims, rbac.PermProcessOperate); !errors.Is(err, rbac.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for viewer process:operate, got %v", err)
	}
}

func TestHTTPAPIRBACInterceptionAndFullDiffAudit(t *testing.T) {
	ctx := context.Background()
	cfg := centercfg.Default()
	st := openStore(t)
	if err := st.SeedDefaults(ctx, "admin", "admin123", "bt_e2e_rbac"); err != nil {
		t.Fatalf("SeedDefaults: %v", err)
	}
	seedNode(t, st, "node-prod-1", map[string]string{"env": "prod"})
	seedNode(t, st, "node-staging-1", map[string]string{"env": "staging"})

	authMgr := auth.NewManager(cfg.Auth.JWTSecret, time.Hour)
	hub := eventhub.New(32)
	sessMgr := session.NewManager(st, hub, log.New(io.Discard, "", 0))
	broker := logbroker.New(sessMgr, 16)
	sched := scheduler.New(st, sessMgr, hub, log.New(io.Discard, "", 0))
	alertEng := alertengine.New(alertengine.Options{Store: st, Hub: hub, MasterKey: cfg.Auth.MasterKey, Logger: log.New(io.Discard, "", 0)})
	enforcer := rbac.New(st)
	auditRec := audit.New(st, hub)

	router := httpapi.NewRouter(httpapi.Dependencies{
		Config:      cfg,
		Store:       st,
		Auth:        authMgr,
		Sessions:    sessMgr,
		Hub:         hub,
		LogBroker:   broker,
		Scheduler:   sched,
		AlertEngine: alertEng,
		RBAC:        enforcer,
		Audit:       auditRec,
	})

	doReq := func(method, path, token string, body any, want int) []byte {
		t.Helper()
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req := httptest.NewRequest(method, path, r)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s status=%d want=%d body=%s", method, path, rec.Code, want, rec.Body.String())
		}
		return rec.Body.Bytes()
	}

	login := func(user, pass string) string {
		raw := doReq(http.MethodPost, "/api/v1/auth/login", "", map[string]string{"username": user, "password": pass}, http.StatusOK)
		var out struct {
			Token string `json:"token"`
		}
		_ = json.Unmarshal(raw, &out)
		return out.Token
	}

	adminTok := login("admin", "admin123")

	// 1) Super admin creates a scoped role "staging_ops" and two users: ops_user (staging_ops) + read_user (viewer).
	doReq(http.MethodPost, "/api/v1/rbac/roles", adminTok, map[string]any{
		"name":          "staging_ops",
		"display_name":  "测试环境运维",
		"permissions":   []string{rbac.PermNodeRead, rbac.PermNodeWrite, rbac.PermProcessRead, rbac.PermProcessOperate, rbac.PermProcessConfig, rbac.PermCronRead, rbac.PermCronWrite, rbac.PermAuditRead},
		"node_selector": map[string]string{"env": "staging"},
	}, http.StatusCreated)

	doReq(http.MethodPost, "/api/v1/rbac/users", adminTok, map[string]any{
		"username": "ops_staging", "password": "secret_ops_password", "role": "staging_ops",
	}, http.StatusCreated)
	doReq(http.MethodPost, "/api/v1/rbac/users", adminTok, map[string]any{
		"username": "readonly_user", "password": "secret_viewer_password", "role": "viewer",
	}, http.StatusCreated)

	opsTok := login("ops_staging", "secret_ops_password")
	viewerTok := login("readonly_user", "secret_viewer_password")

	// 2) Viewer can read nodes and audit logs, but is DENIED (403) on write operations!
	doReq(http.MethodGet, "/api/v1/nodes", viewerTok, nil, http.StatusOK)
	doReq(http.MethodGet, "/api/v1/audit-logs", viewerTok, nil, http.StatusOK)
	doReq(http.MethodPost, "/api/v1/cron-jobs", viewerTok, map[string]any{
		"name": "illegal-job", "cron_expr": "0 */5 * * * *", "command": "echo no", "route_strategy": "BROADCAST",
	}, http.StatusForbidden)

	// 3) Scoped ops_staging is DENIED (403) when targeting node-prod-1, ALLOWED on node-staging-1!
	doReq(http.MethodPut, "/api/v1/nodes/node-prod-1", opsTok, map[string]any{"name": "hijack-prod"}, http.StatusForbidden)
	doReq(http.MethodPost, "/api/v1/processes/action", opsTok, map[string]any{
		"node_ids": []string{"node-prod-1"}, "driver": "supervisor", "program_name": "pay", "action": "restart",
	}, http.StatusForbidden)

	// Allowed: ops_staging pushes v1 & v2 Supervisor config to node-staging-1 -> generates exact raw Unified Diff!
	doReq(http.MethodPost, "/api/v1/processes/config", opsTok, map[string]any{
		"node_ids":  []string{"node-staging-1"},
		"driver":    "supervisor",
		"file_name": "order-worker.conf",
		"content":   "[program:order]\ncommand=/usr/bin/order --workers=2\npassword=top_secret_ini_pw\n",
	}, http.StatusAccepted)
	doReq(http.MethodPost, "/api/v1/processes/config", opsTok, map[string]any{
		"node_ids":  []string{"node-staging-1"},
		"driver":    "supervisor",
		"file_name": "order-worker.conf",
		"content":   "[program:order]\ncommand=/usr/bin/order --workers=8\npassword=top_secret_ini_pw\n",
	}, http.StatusAccepted)

	// 4) Inspect Audit Logs: verify DENIED entries recorded AND Unified Diff captured with redacted secrets!
	deniedRaw := doReq(http.MethodGet, "/api/v1/audit-logs?result_status=DENIED", adminTok, nil, http.StatusOK)
	var deniedList struct {
		Items []model.AuditLog `json:"items"`
		Total int64            `json:"total"`
	}
	_ = json.Unmarshal(deniedRaw, &deniedList)
	if deniedList.Total < 3 {
		t.Fatalf("expected >= 3 DENIED audit logs (viewer cron + ops prod node + ops prod process), got %d", deniedList.Total)
	}

	procAuditsRaw := doReq(http.MethodGet, "/api/v1/audit-logs?module=PROCESS&action=PROCESS_CONFIG_UPDATE", adminTok, nil, http.StatusOK)
	var procAudits struct {
		Items []model.AuditLog `json:"items"`
		Total int64            `json:"total"`
	}
	_ = json.Unmarshal(procAuditsRaw, &procAudits)
	if procAudits.Total != 2 {
		t.Fatalf("expected 2 PROCESS_CONFIG_UPDATE audit logs, got %d", procAudits.Total)
	}
	latestDiff := procAudits.Items[0].DiffText
	if !strings.Contains(latestDiff, "-command=/usr/bin/order --workers=2") || !strings.Contains(latestDiff, "+command=/usr/bin/order --workers=8") {
		t.Fatalf("expected Unified Diff for config update, got:\n%s", latestDiff)
	}
	if strings.Contains(latestDiff, "top_secret_ini_pw") {
		t.Fatalf("INI password leaked into audit diff:\n%s", latestDiff)
	}

	// 5) Ensure user creation audit log did NOT leak plaintext password!
	rbacAuditsRaw := doReq(http.MethodGet, "/api/v1/audit-logs?module=RBAC", adminTok, nil, http.StatusOK)
	if strings.Contains(string(rbacAuditsRaw), "secret_ops_password") || strings.Contains(string(rbacAuditsRaw), "secret_viewer_password") {
		t.Fatal("plaintext user password leaked into RBAC audit log")
	}

	// 6) Verify audit-logs has NO DELETE or PUT endpoints (append-only security boundary -> 404/405).
	delReq := httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/v1/audit-logs/%d", procAudits.Items[0].ID), nil)
	delReq.Header.Set("Authorization", "Bearer "+adminTok)
	delRec := httptest.NewRecorder()
	router.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNotFound && delRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("audit_logs must not allow DELETE, got status %d", delRec.Code)
	}
}
