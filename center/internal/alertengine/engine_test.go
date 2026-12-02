package alertengine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"server-center/center/internal/alertengine"
	"server-center/center/internal/auth"
	centercfg "server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/httpapi"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	"server-center/pkg/alert"
)

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type capturedReq struct {
	URL  string
	Body string
}

func openStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open("sqlite", filepath.Join(t.TempDir(), "center.db"))
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestMuteWindows(t *testing.T) {
	// Tuesday 2026-12-01
	tue2330 := time.Date(2026, 12, 1, 23, 30, 0, 0, time.UTC)
	wed0215 := time.Date(2026, 12, 2, 2, 15, 0, 0, time.UTC)
	wed0700 := time.Date(2026, 12, 2, 7, 0, 0, 0, time.UTC)

	overnight := []model.AlertMuteWindow{
		{
			Name:      "tuesday-night-deploy",
			Days:      []int{int(time.Tuesday)},
			StartTime: "23:00",
			EndTime:   "06:00",
			Timezone:  "UTC",
		},
	}
	if !alertengine.IsMuted(overnight, tue2330) {
		t.Fatal("expected Tuesday 23:30 to be muted")
	}
	if !alertengine.IsMuted(overnight, wed0215) {
		t.Fatal("expected Wednesday 02:15 (overnight tail of Tuesday) to be muted")
	}
	if alertengine.IsMuted(overnight, wed0700) {
		t.Fatal("expected Wednesday 07:00 NOT to be muted")
	}

	oneOff := []model.AlertMuteWindow{
		{
			Name:    "planned-upgrade",
			StartAt: "2026-12-01T10:00:00Z",
			EndAt:   "2026-12-01T12:00:00Z",
		},
	}
	if !alertengine.IsMuted(oneOff, time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)) {
		t.Fatal("expected timestamp inside one-off window to be muted")
	}
	if alertengine.IsMuted(oneOff, time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)) {
		t.Fatal("expected end_at boundary to be exclusive (not muted)")
	}
}

func TestAllFiveRulesCooldownDurationResolveAndMute(t *testing.T) {
	ctx := context.Background()
	st := openStore(t)
	hub := eventhub.New(32)

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	var sentMu sync.Mutex
	var sent []capturedReq
	mockClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(req.Body)
			sentMu.Lock()
			sent = append(sent, capturedReq{URL: req.URL.String(), Body: string(raw)})
			sentMu.Unlock()
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}
	sentCount := func() int {
		sentMu.Lock()
		defer sentMu.Unlock()
		return len(sent)
	}

	eng := alertengine.New(alertengine.Options{
		Store:      st,
		Hub:        hub,
		MasterKey:  "test-master-key-32bytes-secret!!",
		Logger:     log.New(io.Discard, "", 0),
		HTTPClient: mockClient,
		NowFunc:    getNow,
	})

	// Create one encrypted DingTalk channel.
	encCfg, err := eng.EncryptChannelConfig(alert.ChannelConfig{
		WebhookURL: "https://oapi.dingtalk.com/robot/send?access_token=t1",
		Secret:     "SEC_test_secret",
	})
	if err != nil {
		t.Fatalf("EncryptChannelConfig: %v", err)
	}
	ch := &model.AlertChannel{
		Name:                "sre-dingtalk",
		Type:                alert.TypeDingTalk,
		EncryptedConfigJSON: encCfg,
		Enabled:             true,
	}
	if err := st.CreateAlertChannel(ctx, ch); err != nil {
		t.Fatalf("CreateAlertChannel: %v", err)
	}

	mustCreateRule := func(r *model.AlertRule) *model.AlertRule {
		r.ChannelIDs = []uint64{ch.ID}
		r.Enabled = true
		if err := alertengine.ValidateRule(r); err != nil {
			t.Fatalf("ValidateRule %s: %v", r.Name, err)
		}
		if err := st.CreateAlertRule(ctx, r); err != nil {
			t.Fatalf("CreateAlertRule %s: %v", r.Name, err)
		}
		return r
	}

	// Rule 1: NODE_OFFLINE (cooldown 600s)
	mustCreateRule(&model.AlertRule{
		Name:        "node-offline",
		TargetType:  model.AlertTargetNodeOffline,
		CooldownSec: 600,
	})
	// Rule 2: NODE_HIGH_LOAD (load1 >= 4.0 sustained for 60s)
	mustCreateRule(&model.AlertRule{
		Name:        "high-load",
		TargetType:  model.AlertTargetNodeHighLoad,
		Condition:   model.AlertCondition{Metric: "load1", Threshold: 4.0, DurationSec: 60},
		CooldownSec: 300,
	})
	// Rule 3: PROC_FATAL (matching "order-")
	mustCreateRule(&model.AlertRule{
		Name:        "proc-fatal",
		TargetType:  model.AlertTargetProcFatal,
		Condition:   model.AlertCondition{ProcessPattern: "order-"},
		CooldownSec: 300,
	})
	// Rule 4: CRON_FAILED (both FAILED and TIMEOUT)
	mustCreateRule(&model.AlertRule{
		Name:        "cron-failed",
		TargetType:  model.AlertTargetCronFailed,
		CooldownSec: 300,
	})
	// Rule 5: QUEUE_BACKLOG (>= 1000) with maintenance mute window 22:00-23:00 UTC
	mustCreateRule(&model.AlertRule{
		Name:        "queue-backlog",
		TargetType:  model.AlertTargetQueueBacklog,
		Condition:   model.AlertCondition{QueuePattern: "orders", Threshold: 1000},
		CooldownSec: 300,
		MuteWindows: []model.AlertMuteWindow{
			{Name: "nightly-batch", StartTime: "22:00", EndTime: "23:00", Timezone: "UTC"},
		},
	})

	node := &model.Node{
		ID:        "node-1",
		Name:      "prod-node-1",
		Hostname:  "prod-node-1",
		PrimaryIP: "10.0.0.1",
		Labels:    map[string]string{"env": "prod"},
	}

	// --- Test 1: NODE_OFFLINE + fingerprint cooldown + auto-resolve ---
	eng.EvaluateNodeOffline(ctx, node)
	if sentCount() != 1 {
		t.Fatalf("expected 1 notification on first NODE_OFFLINE, got %d", sentCount())
	}
	// Repeat within 600s cooldown -> MUST be suppressed!
	advance(120 * time.Second)
	eng.EvaluateNodeOffline(ctx, node)
	if sentCount() != 1 {
		t.Fatalf("expected duplicate NODE_OFFLINE suppressed within cooldown, got %d", sentCount())
	}
	// Node reconnects -> auto-resolves & sends RESOLVED notification!
	advance(60 * time.Second)
	eng.EvaluateNodeOnline(ctx, node)
	if sentCount() != 2 {
		t.Fatalf("expected RESOLVED notification on node online, got %d", sentCount())
	}

	// --- Test 2: NODE_HIGH_LOAD with duration_sec=60 ---
	eng.EvaluateNodeMetrics(ctx, node, model.NodeMetricsSnapshot{Load1: 5.5}, nil)
	if sentCount() != 2 {
		t.Fatalf("should not fire before duration_sec=60 elapses, got %d", sentCount())
	}
	advance(30 * time.Second)
	eng.EvaluateNodeMetrics(ctx, node, model.NodeMetricsSnapshot{Load1: 6.0}, nil)
	if sentCount() != 2 {
		t.Fatalf("still within 60s sustained window, got %d", sentCount())
	}
	advance(35 * time.Second)
	eng.EvaluateNodeMetrics(ctx, node, model.NodeMetricsSnapshot{Load1: 6.2}, nil)
	if sentCount() != 3 {
		t.Fatalf("expected NODE_HIGH_LOAD to fire after 65s >= 60s, got %d", sentCount())
	}
	// Drop below threshold -> resolves.
	advance(10 * time.Second)
	eng.EvaluateNodeMetrics(ctx, node, model.NodeMetricsSnapshot{Load1: 1.2}, nil)
	if sentCount() != 4 {
		t.Fatalf("expected NODE_HIGH_LOAD RESOLVED notification, got %d", sentCount())
	}

	// --- Test 3: PROC_FATAL ---
	eng.EvaluateNodeMetrics(ctx, node, model.NodeMetricsSnapshot{Load1: 0.5}, []model.NodeProcess{
		{NodeID: "node-1", Driver: "supervisor", Name: "other-svc", State: "FATAL"},    // pattern mismatch
		{NodeID: "node-1", Driver: "supervisor", Name: "order-worker", State: "FATAL"}, // matches
	})
	if sentCount() != 5 {
		t.Fatalf("expected 1 PROC_FATAL alert for order-worker, got %d", sentCount())
	}
	// Recover to RUNNING -> resolves.
	advance(5 * time.Second)
	eng.EvaluateNodeMetrics(ctx, node, model.NodeMetricsSnapshot{Load1: 0.5}, []model.NodeProcess{
		{NodeID: "node-1", Driver: "supervisor", Name: "order-worker", State: "RUNNING"},
	})
	if sentCount() != 6 {
		t.Fatalf("expected PROC_FATAL RESOLVED notification, got %d", sentCount())
	}

	// --- Test 4: CRON_FAILED (FAILED + resolve + TIMEOUT) ---
	eng.EvaluateCronRun(ctx, &model.CronJobRun{
		RunUUID: "r-fail-1", JobID: 42, NodeID: "node-1", Status: "FAILED", ExitCode: 2, ErrorMsg: "exit 2",
	})
	if sentCount() != 7 {
		t.Fatalf("expected CRON_FAILED alert on FAILED, got %d", sentCount())
	}
	eng.EvaluateCronRun(ctx, &model.CronJobRun{
		RunUUID: "r-ok-2", JobID: 42, NodeID: "node-1", Status: "SUCCEEDED", ExitCode: 0,
	})
	if sentCount() != 8 {
		t.Fatalf("expected CRON_FAILED RESOLVED on SUCCEEDED, got %d", sentCount())
	}
	eng.EvaluateCronRun(ctx, &model.CronJobRun{
		RunUUID: "r-to-3", JobID: 42, NodeID: "node-1", Status: "TIMEOUT", ExitCode: -1, ErrorMsg: "timed out",
	})
	if sentCount() != 9 {
		t.Fatalf("expected CRON_FAILED alert on TIMEOUT, got %d", sentCount())
	}

	// --- Test 5: QUEUE_BACKLOG outside vs inside maintenance mute window ---
	eng.EvaluateQueueBacklog(ctx, "laravel:queues:orders", 1500, map[string]string{"env": "prod"})
	if sentCount() != 10 {
		t.Fatalf("expected QUEUE_BACKLOG alert outside mute window, got %d", sentCount())
	}
	// Resolve backlog first.
	eng.EvaluateQueueBacklog(ctx, "laravel:queues:orders", 50, nil)
	if sentCount() != 11 {
		t.Fatalf("expected QUEUE_BACKLOG RESOLVED, got %d", sentCount())
	}

	// Move clock inside 22:00-23:00 UTC mute window -> should persist SILENCED event with ZERO external dispatch!
	clockMu.Lock()
	now = time.Date(2026, 12, 1, 22, 30, 0, 0, time.UTC)
	clockMu.Unlock()

	eng.EvaluateQueueBacklog(ctx, "laravel:queues:orders", 2500, nil)
	if sentCount() != 11 {
		t.Fatalf("expected muted QUEUE_BACKLOG to suppress external delivery, got %d", sentCount())
	}
	silencedEvents, total, err := st.ListAlertEvents(ctx, store.AlertEventFilter{Status: model.AlertStatusSilenced})
	if err != nil || total != 1 || len(silencedEvents) != 1 {
		t.Fatalf("expected 1 SILENCED event persisted, got total=%d err=%v", total, err)
	}
}

func TestAlertHTTPAPIEncryptionMaskingAndTestSend(t *testing.T) {
	ctx := context.Background()
	cfg := centercfg.Default()
	st := openStore(t)
	if err := st.SeedDefaults(ctx, "admin", "admin123", "bt_alert_api"); err != nil {
		t.Fatalf("SeedDefaults: %v", err)
	}
	authMgr := auth.NewManager(cfg.Auth.JWTSecret, time.Hour)
	hub := eventhub.New(16)
	sessMgr := session.NewManager(st, hub, log.New(io.Discard, "", 0))
	broker := logbroker.New(sessMgr, 16)

	var lastURL string
	eng := alertengine.New(alertengine.Options{
		Store:     st,
		Hub:       hub,
		MasterKey: cfg.Auth.MasterKey,
		Logger:    log.New(io.Discard, "", 0),
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				lastURL = req.URL.String()
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"errcode":0}`)),
					Header:     make(http.Header),
				}, nil
			}),
		},
	})

	router := httpapi.NewRouter(httpapi.Dependencies{
		Config:      cfg,
		Store:       st,
		Auth:        authMgr,
		Sessions:    sessMgr,
		Hub:         hub,
		LogBroker:   broker,
		AlertEngine: eng,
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

	loginRaw := doReq(http.MethodPost, "/api/v1/auth/login", "", map[string]string{
		"username": "admin", "password": "admin123",
	}, http.StatusOK)
	var loginOut struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(loginRaw, &loginOut)
	tok := loginOut.Token

	// 1) Create DingTalk channel -> API must mask secret, DB must store AES-256-GCM ciphertext.
	createRaw := doReq(http.MethodPost, "/api/v1/alert-channels", tok, map[string]any{
		"name": "prod-dingtalk",
		"type": "dingtalk",
		"config": map[string]any{
			"webhook_url": "https://oapi.dingtalk.com/robot/send?access_token=abc",
			"secret":      "SEC_plaintext_must_be_encrypted",
		},
	}, http.StatusCreated)
	var createdCh struct {
		Channel model.AlertChannel `json:"channel"`
	}
	_ = json.Unmarshal(createRaw, &createdCh)
	if createdCh.Channel.Config == nil || createdCh.Channel.Config.Secret != alert.SecretMask {
		t.Fatalf("expected secret masked in API response, got %+v", createdCh.Channel.Config)
	}

	dbCh, _ := st.GetAlertChannel(ctx, createdCh.Channel.ID)
	if strings.Contains(dbCh.EncryptedConfigJSON, "SEC_plaintext_must_be_encrypted") {
		t.Fatal("plaintext secret must NEVER appear in encrypted_config_json")
	}

	// 2) Update channel with masked secret "******" -> preserves original secret.
	doReq(http.MethodPut, fmt.Sprintf("/api/v1/alert-channels/%d", createdCh.Channel.ID), tok, map[string]any{
		"name": "prod-dingtalk-v2",
		"type": "dingtalk",
		"config": map[string]any{
			"webhook_url": "https://oapi.dingtalk.com/robot/send?access_token=abc",
			"secret":      alert.SecretMask,
		},
	}, http.StatusOK)

	// 3) Test send channel -> decrypts preserved secret and attaches DingTalk HMAC timestamp & sign!
	doReq(http.MethodPost, fmt.Sprintf("/api/v1/alert-channels/%d/test", createdCh.Channel.ID), tok, nil, http.StatusOK)
	if !strings.Contains(lastURL, "timestamp=") || !strings.Contains(lastURL, "sign=") {
		t.Fatalf("expected DingTalk signed URL on test send, got %q", lastURL)
	}

	// 4) Create + toggle AlertRule + list events + manual resolve.
	ruleRaw := doReq(http.MethodPost, "/api/v1/alert-rules", tok, map[string]any{
		"name":         "api-node-offline",
		"target_type":  "NODE_OFFLINE",
		"cooldown_sec": 600,
		"channel_ids":  []uint64{createdCh.Channel.ID},
	}, http.StatusCreated)
	var createdRule struct {
		Rule model.AlertRule `json:"rule"`
	}
	_ = json.Unmarshal(ruleRaw, &createdRule)

	eng.EvaluateNodeOffline(ctx, &model.Node{ID: "node-x", Name: "node-x"})
	evListRaw := doReq(http.MethodGet, "/api/v1/alert-events?status=FIRING", tok, nil, http.StatusOK)
	var evList struct {
		Items []model.AlertEvent `json:"items"`
		Total int64              `json:"total"`
	}
	_ = json.Unmarshal(evListRaw, &evList)
	if evList.Total != 1 {
		t.Fatalf("expected 1 FIRING alert event, got %d", evList.Total)
	}

	doReq(http.MethodPost, fmt.Sprintf("/api/v1/alert-events/%d/resolve", evList.Items[0].ID), tok, nil, http.StatusOK)
	doReq(http.MethodPatch, fmt.Sprintf("/api/v1/alert-rules/%d/toggle", createdRule.Rule.ID), tok, map[string]bool{"enabled": false}, http.StatusOK)
	doReq(http.MethodDelete, fmt.Sprintf("/api/v1/alert-rules/%d", createdRule.Rule.ID), tok, nil, http.StatusOK)
}
