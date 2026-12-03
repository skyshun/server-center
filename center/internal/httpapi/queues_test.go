package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"server-center/center/internal/audit"
	"server-center/center/internal/auth"
	centercfg "server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/httpapi"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/queue"
	"server-center/center/internal/rbac"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	"server-center/pkg/decoder"
	"server-center/pkg/queuedriver"
)

type stubQueueDriver struct {
	mu    sync.Mutex
	ready map[string][]queuedriver.RawMessage
	dlq   map[string][]queuedriver.RawMessage
}

func (s *stubQueueDriver) Type() string               { return "redis" }
func (s *stubQueueDriver) Ping(context.Context) error { return nil }
func (s *stubQueueDriver) Close() error               { return nil }
func (s *stubQueueDriver) ListQueueStats(context.Context, string) ([]queuedriver.QueueStats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return []queuedriver.QueueStats{
		{
			QueueName:       "laravel:queues:orders",
			Layout:          queuedriver.LayoutLaravelRedis,
			ReadyCount:      int64(len(s.ready["laravel:queues:orders"])),
			DeadLetterCount: int64(len(s.dlq["laravel:queues:orders:failed"])),
			DeadLetterKey:   "laravel:queues:orders:failed",
			ConsumeRateSec:  12.5,
		},
	}, nil
}
func (s *stubQueueDriver) PeekReady(_ context.Context, q string, _, _ int64) ([]queuedriver.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]queuedriver.RawMessage(nil), s.ready[q]...), nil
}
func (s *stubQueueDriver) PeekDelayed(context.Context, string, int64, int64) ([]queuedriver.RawMessage, error) {
	return nil, nil
}
func (s *stubQueueDriver) PeekDeadLetters(_ context.Context, q string, _, _ int64) ([]queuedriver.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]queuedriver.RawMessage(nil), s.dlq[q]...), nil
}
func (s *stubQueueDriver) ReplayDeadLetters(_ context.Context, dlq, target string, msgIDs []string, _ int) (queuedriver.ReplayResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	want := map[string]bool{}
	for _, id := range msgIDs {
		want[id] = true
	}
	replayed := 0
	var rem []queuedriver.RawMessage
	for _, m := range s.dlq[dlq] {
		if len(want) == 0 || want[m.ID] {
			s.ready[target] = append(s.ready[target], m)
			replayed++
		} else {
			rem = append(rem, m)
		}
	}
	s.dlq[dlq] = rem
	req := len(msgIDs)
	if req == 0 {
		req = replayed
	}
	return queuedriver.ReplayResult{Requested: req, Replayed: replayed, Skipped: req - replayed}, nil
}
func (s *stubQueueDriver) DeleteDeadLetters(_ context.Context, dlq string, msgIDs []string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	want := map[string]bool{}
	for _, id := range msgIDs {
		want[id] = true
	}
	del := 0
	var rem []queuedriver.RawMessage
	for _, m := range s.dlq[dlq] {
		if want[m.ID] {
			del++
		} else {
			rem = append(rem, m)
		}
	}
	s.dlq[dlq] = rem
	return del, nil
}
func (s *stubQueueDriver) PurgeQueue(_ context.Context, q string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := int64(len(s.ready[q]))
	delete(s.ready, q)
	return n, nil
}

func TestQueueHTTPAPIEndToEndRBACAndAudit(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	if err := st.SeedDefaults(ctx, "admin", "admin123", "bt_test_token"); err != nil {
		t.Fatalf("seed defaults: %v", err)
	}
	// Create a read-only viewer user to test RBAC 403 enforcement.
	viewerHash, _ := auth.HashPassword("viewer123")
	if err := st.CreateUser(ctx, &model.User{
		Username:     "viewer1",
		DisplayName:  "Viewer",
		PasswordHash: viewerHash,
		Role:         "viewer",
		Status:       "ACTIVE",
	}); err != nil {
		t.Fatalf("create viewer user: %v", err)
	}

	authMgr := auth.NewManager("test-jwt-secret", time.Hour)
	hub := eventhub.New(32)
	sessMgr := session.NewManager(st, hub, log.Default())
	broker := logbroker.New(sessMgr, 16)
	rbacEnf := rbac.New(st)
	auditRec := audit.New(st, hub)

	phpRaw := `O:14:"App\Jobs\Order":1:{s:2:"id";i:777;}`
	gzBytes, _ := decoder.NewGzipDecoder(0).Encode(ctx, []byte(phpRaw))
	b64Bytes, _ := decoder.NewBase64Decoder().Encode(ctx, gzBytes)

	stubDrv := &stubQueueDriver{
		ready: map[string][]queuedriver.RawMessage{
			"laravel:queues:orders": {{ID: "msg-1", Queue: "laravel:queues:orders", Payload: b64Bytes}},
		},
		dlq: map[string][]queuedriver.RawMessage{
			"laravel:queues:orders:failed": {
				{ID: "dlq-a", Queue: "laravel:queues:orders:failed", Payload: b64Bytes},
				{ID: "dlq-b", Queue: "laravel:queues:orders:failed", Payload: b64Bytes},
			},
		},
	}

	queueMgr := queue.NewManager(queue.Options{
		Store:     st,
		Hub:       hub,
		MasterKey: "http-test-master-key",
		DriverFactory: func(_ *model.QueueConnection, _ string) (queuedriver.QueueDriver, error) {
			return stubDrv, nil
		},
	})
	defer queueMgr.Close()

	router := httpapi.NewRouter(httpapi.Dependencies{
		Config:       centercfg.Default(),
		Store:        st,
		Auth:         authMgr,
		Sessions:     sessMgr,
		Hub:          hub,
		LogBroker:    broker,
		QueueManager: queueMgr,
		RBAC:         rbacEnf,
		Audit:        auditRec,
	})

	doJSON := func(method, path, token string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	login := func(user, pass string) string {
		rec := doJSON(http.MethodPost, "/api/v1/auth/login", "", map[string]string{
			"username": user,
			"password": pass,
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("login %s failed: %d %s", user, rec.Code, rec.Body.String())
		}
		var resp struct {
			Token string `json:"token"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		return resp.Token
	}

	adminTok := login("admin", "admin123")
	viewerTok := login("viewer1", "viewer123")

	// 1. Viewer cannot create queue connection (403 Forbidden).
	rec := doJSON(http.MethodPost, "/api/v1/queues/connections", viewerTok, map[string]any{
		"name":   "forbidden-redis",
		"driver": "redis",
		"dsn":    "redis://:secret999@127.0.0.1:6379/0",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for viewer create connection, got %d %s", rec.Code, rec.Body.String())
	}

	// 2. Admin creates Redis connection -> response must mask password.
	rec = doJSON(http.MethodPost, "/api/v1/queues/connections", adminTok, map[string]any{
		"name":             "main-redis",
		"driver":           "redis",
		"dsn":              "redis://ops:secret999@127.0.0.1:6379/0",
		"default_decoders": []string{"json_pretty"},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create connection failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "secret999") {
		t.Fatalf("response leaked plaintext DSN secret: %s", rec.Body.String())
	}
	var createResp struct {
		Connection model.QueueConnection `json:"connection"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &createResp)
	connID := createResp.Connection.ID
	if createResp.Connection.MaskedDSN != "redis://ops:******@127.0.0.1:6379/0" {
		t.Fatalf("unexpected masked_dsn: %q", createResp.Connection.MaskedDSN)
	}

	// 3. Create pipeline for laravel orders with base64 -> gzip -> php_serialize -> json_pretty.
	rec = doJSON(http.MethodPost, fmt.Sprintf("/api/v1/queues/connections/%d/pipelines", connID), adminTok, map[string]any{
		"queue_pattern": "laravel:queues:order*",
		"queue_layout":  "laravel_redis",
		"dlq_name":      "laravel:queues:orders:failed",
		"decoder_chain": []string{"base64", "gzip", "php_serialize", "json_pretty"},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create pipeline failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4. Viewer CAN read decoders, stats, and peek decoded messages.
	rec = doJSON(http.MethodGet, "/api/v1/queues/decoders", viewerTok, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "php_serialize") {
		t.Fatalf("list decoders failed: %d %s", rec.Code, rec.Body.String())
	}

	rec = doJSON(http.MethodGet, fmt.Sprintf("/api/v1/queues/connections/%d/stats", connID), viewerTok, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "laravel:queues:orders") {
		t.Fatalf("list stats failed: %d %s", rec.Code, rec.Body.String())
	}

	rec = doJSON(http.MethodGet, fmt.Sprintf("/api/v1/queues/connections/%d/messages?queue=laravel:queues:orders&kind=dlq", connID), viewerTok, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("peek decoded dlq failed: %d %s", rec.Code, rec.Body.String())
	}
	var peekResp queue.PeekResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &peekResp); err != nil || len(peekResp.Items) != 2 || peekResp.Items[0].Decoded == nil || !strings.Contains(peekResp.Items[0].Decoded.Formatted, `"id": 777`) {
		t.Fatalf("peek decoded dlq unexpected body: %s", rec.Body.String())
	}

	// 5. Interactive decode preview endpoint.
	rec = doJSON(http.MethodPost, "/api/v1/queues/decode-preview", viewerTok, map[string]any{
		"payload":       string(b64Bytes),
		"decoder_chain": []string{"base64", "gzip", "php_serialize"},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("decode-preview failed: %d %s", rec.Code, rec.Body.String())
	}
	var previewResp struct {
		Decoded decoder.DecodedView `json:"decoded"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &previewResp); err != nil || !strings.Contains(previewResp.Decoded.Formatted, `App\\Jobs\\Order`) {
		t.Fatalf("decode-preview unexpected body: %s", rec.Body.String())
	}

	// 6. Admin replays 1 DLQ message and deletes 1 DLQ message.
	rec = doJSON(http.MethodPost, fmt.Sprintf("/api/v1/queues/connections/%d/dlq/replay", connID), adminTok, map[string]any{
		"dlq":          "laravel:queues:orders:failed",
		"target_queue": "laravel:queues:orders",
		"msg_ids":      []string{"dlq-a"},
	})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"replayed":1`) {
		t.Fatalf("dlq replay failed: %d %s", rec.Code, rec.Body.String())
	}

	rec = doJSON(http.MethodPost, fmt.Sprintf("/api/v1/queues/connections/%d/dlq/delete", connID), adminTok, map[string]any{
		"dlq":     "laravel:queues:orders:failed",
		"msg_ids": []string{"dlq-b"},
	})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"deleted":1`) {
		t.Fatalf("dlq delete failed: %d %s", rec.Code, rec.Body.String())
	}

	// 7. Purge requires exact confirm_queue_name double-confirmation and returns 202 Accepted AsyncTask.
	rec = doJSON(http.MethodPost, fmt.Sprintf("/api/v1/queues/connections/%d/purge", connID), adminTok, map[string]any{
		"queue_name":         "laravel:queues:orders",
		"confirm_queue_name": "wrong-name",
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on mismatched purge confirmation, got %d", rec.Code)
	}

	rec = doJSON(http.MethodPost, fmt.Sprintf("/api/v1/queues/connections/%d/purge", connID), adminTok, map[string]any{
		"queue_name":         "laravel:queues:orders",
		"confirm_queue_name": "laravel:queues:orders",
	})
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"action":"QUEUE_PURGE"`) {
		t.Fatalf("expected 202 Accepted for async purge, got %d %s", rec.Code, rec.Body.String())
	}

	// 8. Structured connection with special-char password + SSH tunnel + /connections/test + secret preservation on update.
	rec = doJSON(http.MethodPost, "/api/v1/queues/connections/test", adminTok, map[string]any{
		"driver":   "redis",
		"db_index": 0,
		"options": map[string]any{
			"host":     "172.16.0.50",
			"port":     10001,
			"password": "p@ss#word:999!",
			"ssh": map[string]any{
				"enabled":   true,
				"host":      "59.63.165.50",
				"port":      22,
				"username":  "root",
				"auth_type": "password",
				"password":  "sshBastionSecret!",
			},
		},
	})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("test connection failed: %d %s", rec.Code, rec.Body.String())
	}

	rec = doJSON(http.MethodPost, "/api/v1/queues/connections", adminTok, map[string]any{
		"name":     "prod-ssh-redis",
		"driver":   "redis",
		"db_index": 2,
		"options": map[string]any{
			"host":     "172.16.0.50",
			"port":     10001,
			"password": "p@ss#word:999!",
			"ssh": map[string]any{
				"enabled":   true,
				"host":      "59.63.165.50",
				"port":      22,
				"username":  "root",
				"auth_type": "password",
				"password":  "sshBastionSecret!",
			},
		},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create ssh connection failed: %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "p@ss#word:999!") || strings.Contains(rec.Body.String(), "sshBastionSecret!") {
		t.Fatalf("response leaked Redis or SSH plaintext secret: %s", rec.Body.String())
	}
	var sshConnResp struct {
		Connection model.QueueConnection `json:"connection"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &sshConnResp)
	if sshConnResp.Connection.Options == nil || !sshConnResp.Connection.Options.SSH.Enabled || sshConnResp.Connection.Options.SSH.Password != "******" {
		t.Fatalf("expected masked SSH options in response: %+v", sshConnResp.Connection.Options)
	}

	// Updating with masked "******" preserves stored plaintext Redis & SSH passwords.
	rec = doJSON(http.MethodPut, fmt.Sprintf("/api/v1/queues/connections/%d", sshConnResp.Connection.ID), adminTok, map[string]any{
		"name":     "prod-ssh-redis-renamed",
		"driver":   "redis",
		"db_index": 3,
		"options": map[string]any{
			"host":     "172.16.0.50",
			"port":     10001,
			"password": "******",
			"ssh": map[string]any{
				"enabled":   true,
				"host":      "59.63.165.50",
				"port":      22,
				"username":  "root",
				"auth_type": "password",
				"password":  "******",
			},
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("update ssh connection failed: %d %s", rec.Code, rec.Body.String())
	}
	storedSSH, err := st.GetQueueConnection(ctx, sshConnResp.Connection.ID)
	if err != nil {
		t.Fatalf("get updated ssh conn: %v", err)
	}
	decOpts, err := queueMgr.DecryptOptions(storedSSH.EncryptedOptionsJSON)
	if err != nil || decOpts.Password != "p@ss#word:999!" || decOpts.SSH.Password != "sshBastionSecret!" {
		t.Fatalf("update did not preserve stored secrets: err=%v opts=%+v", err, decOpts)
	}

	// 9. Verify immutable QUEUE audit logs were recorded without leaking any plaintext secret.
	logs, total, err := st.ListAuditLogs(ctx, store.AuditLogFilter{Module: "QUEUE", Limit: 20})
	if err != nil || total < 4 {
		t.Fatalf("expected >=4 QUEUE audit logs, got total=%d err=%v", total, err)
	}
	for _, entry := range logs {
		for _, secret := range []string{"secret999", "p@ss#word:999!", "sshBastionSecret!"} {
			if strings.Contains(entry.AfterJSON, secret) || strings.Contains(entry.DiffText, secret) {
				t.Fatalf("audit log leaked plaintext secret %q: %+v", secret, entry)
			}
		}
	}
}
