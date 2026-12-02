package alert_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"server-center/pkg/alert"
)

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func mockHTTPClient(fn func(req *http.Request, body []byte) (int, string)) *http.Client {
	return &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(req.Body)
			status, respBody := fn(req, raw)
			return &http.Response{
				StatusCode: status,
				Body:       io.NopCloser(strings.NewReader(respBody)),
				Header:     make(http.Header),
			}, nil
		}),
	}
}

func sampleEvent() alert.Event {
	return alert.Event{
		Fingerprint: "NODE_OFFLINE:node-01",
		RuleName:    "节点离线告警",
		Severity:    alert.SeverityCritical,
		Status:      "FIRING",
		Target:      "node-01",
		Summary:     "节点 node-01 心跳超时离线",
		Labels:      map[string]string{"env": "prod"},
		Details:     map[string]any{"load1": 4.2},
		FiredAt:     time.Date(2026, 12, 1, 15, 0, 0, 0, time.UTC),
	}
}

func TestMaskAndMergeSecrets(t *testing.T) {
	orig := alert.ChannelConfig{
		WebhookURL:   "https://hooks.example.com/1",
		Secret:       "SEC_super_secret",
		SMTPPassword: "smtp_password_123",
		Headers: map[string]string{
			"Authorization": "Bearer topsecret",
			"X-Env":         "prod",
		},
	}
	masked := alert.MaskConfig(orig)
	if masked.Secret != alert.SecretMask || masked.SMTPPassword != alert.SecretMask {
		t.Fatalf("expected secret and smtp password masked, got %+v", masked)
	}
	if masked.Headers["Authorization"] != alert.SecretMask || masked.Headers["X-Env"] != "prod" {
		t.Fatalf("unexpected masked headers: %+v", masked.Headers)
	}

	merged := alert.MergeMaskedSecrets(masked, orig)
	if merged.Secret != orig.Secret || merged.SMTPPassword != orig.SMTPPassword || merged.Headers["Authorization"] != "Bearer topsecret" {
		t.Fatalf("MergeMaskedSecrets failed to preserve originals: %+v", merged)
	}
}

func TestFeishuChannelWithSign(t *testing.T) {
	fixedNow := time.Unix(1700000000, 0)
	var gotBody map[string]any

	ch, err := alert.NewChannel(alert.TypeFeishu, alert.ChannelConfig{
		WebhookURL: "https://open.feishu.cn/open-apis/bot/v2/hook/test-id",
		Secret:     "feishu-secret-key",
	}, "", alert.FactoryOptions{
		NowFunc: func() time.Time { return fixedNow },
		HTTPClient: mockHTTPClient(func(_ *http.Request, body []byte) (int, string) {
			_ = json.Unmarshal(body, &gotBody)
			return http.StatusOK, `{"code":0}`
		}),
	})
	if err != nil {
		t.Fatalf("NewChannel feishu: %v", err)
	}
	if err := ch.Send(context.Background(), sampleEvent()); err != nil {
		t.Fatalf("Feishu Send: %v", err)
	}
	wantSign := alert.SignFeishu(fixedNow.Unix(), "feishu-secret-key")
	if gotBody["sign"] != wantSign || gotBody["timestamp"] != "1700000000" {
		t.Fatalf("unexpected feishu sign payload: %+v", gotBody)
	}
}

func TestWeComChannel(t *testing.T) {
	var gotBody map[string]any
	ch, err := alert.NewChannel(alert.TypeWeCom, alert.ChannelConfig{
		WebhookURL: "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc",
	}, "ALERT {{.RuleName}} -> {{.Target}}", alert.FactoryOptions{
		HTTPClient: mockHTTPClient(func(_ *http.Request, body []byte) (int, string) {
			_ = json.Unmarshal(body, &gotBody)
			return http.StatusOK, `{"errcode":0}`
		}),
	})
	if err != nil {
		t.Fatalf("NewChannel wecom: %v", err)
	}
	if err := ch.Send(context.Background(), sampleEvent()); err != nil {
		t.Fatalf("WeCom Send: %v", err)
	}
	md, _ := gotBody["markdown"].(map[string]any)
	if gotBody["msgtype"] != "markdown" || md["content"] != "ALERT 节点离线告警 -> node-01" {
		t.Fatalf("unexpected wecom payload: %+v", gotBody)
	}
}

func TestDingTalkChannelWithHMACSign(t *testing.T) {
	fixedNow := time.UnixMilli(1700000000123)
	var gotURL *url.URL
	var gotBody map[string]any

	ch, err := alert.NewChannel(alert.TypeDingTalk, alert.ChannelConfig{
		WebhookURL: "https://oapi.dingtalk.com/robot/send?access_token=tok123",
		Secret:     "SEC1234567890",
	}, "", alert.FactoryOptions{
		NowFunc: func() time.Time { return fixedNow },
		HTTPClient: mockHTTPClient(func(req *http.Request, body []byte) (int, string) {
			gotURL = req.URL
			_ = json.Unmarshal(body, &gotBody)
			return http.StatusOK, `{"errcode":0}`
		}),
	})
	if err != nil {
		t.Fatalf("NewChannel dingtalk: %v", err)
	}
	if err := ch.Send(context.Background(), sampleEvent()); err != nil {
		t.Fatalf("DingTalk Send: %v", err)
	}
	q := gotURL.Query()
	wantSign := alert.SignDingTalk(fixedNow.UnixMilli(), "SEC1234567890")
	if q.Get("access_token") != "tok123" || q.Get("timestamp") != "1700000000123" || q.Get("sign") != wantSign {
		t.Fatalf("unexpected dingtalk query params: %v (want sign=%s)", q, wantSign)
	}
	if gotBody["msgtype"] != "markdown" {
		t.Fatalf("expected markdown msgtype, got %+v", gotBody)
	}
}

func TestWebhookChannelWithCustomJSONTemplateAndHMAC(t *testing.T) {
	var gotSig string
	var gotHeader string
	var gotBody []byte

	ch, err := alert.NewChannel(alert.TypeWebhook, alert.ChannelConfig{
		WebhookURL: "https://alerts.internal/hook",
		Secret:     "hook-secret",
		Headers:    map[string]string{"X-Team": "sre"},
	}, `{"fp":"{{.Fingerprint}}","sev":"{{.Severity}}"}`, alert.FactoryOptions{
		HTTPClient: mockHTTPClient(func(req *http.Request, body []byte) (int, string) {
			gotSig = req.Header.Get("X-ServerCenter-Signature-256")
			gotHeader = req.Header.Get("X-Team")
			gotBody = body
			return http.StatusAccepted, `ok`
		}),
	})
	if err != nil {
		t.Fatalf("NewChannel webhook: %v", err)
	}
	if err := ch.Send(context.Background(), sampleEvent()); err != nil {
		t.Fatalf("Webhook Send: %v", err)
	}
	if string(gotBody) != `{"fp":"NODE_OFFLINE:node-01","sev":"CRITICAL"}` {
		t.Fatalf("unexpected webhook body: %s", string(gotBody))
	}
	if gotHeader != "sre" || gotSig != alert.SignWebhook(gotBody, "hook-secret") {
		t.Fatalf("unexpected headers: X-Team=%q sig=%q", gotHeader, gotSig)
	}
}

func TestEmailChannel(t *testing.T) {
	var sentRaw string
	ch, err := alert.NewChannel(alert.TypeEmail, alert.ChannelConfig{
		SMTPHost: "smtp.example.com",
		SMTPPort: 587,
		From:     "ops@example.com",
		To:       []string{"oncall@example.com"},
	}, "", alert.FactoryOptions{
		EmailSender: func(_ context.Context, _ alert.ChannelConfig, rawMsg []byte) error {
			sentRaw = string(rawMsg)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewChannel email: %v", err)
	}
	if err := ch.Send(context.Background(), sampleEvent()); err != nil {
		t.Fatalf("Email Send: %v", err)
	}
	if !strings.Contains(sentRaw, "Subject: [FIRING][CRITICAL] 节点离线告警") || !strings.Contains(sentRaw, "NODE_OFFLINE:node-01") {
		t.Fatalf("unexpected email payload:\n%s", sentRaw)
	}
}
