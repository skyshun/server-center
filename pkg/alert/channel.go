package alert

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"sort"
	"strings"
	"text/template"
	"time"
)

// Severity defines standard alert severity levels.
type Severity string

const (
	SeverityInfo     Severity = "INFO"
	SeverityWarning  Severity = "WARN"
	SeverityCritical Severity = "CRITICAL"
)

// Channel type constants.
const (
	TypeFeishu   = "feishu"
	TypeWeCom    = "wecom"
	TypeDingTalk = "dingtalk"
	TypeWebhook  = "webhook"
	TypeEmail    = "email"

	// SecretMask is returned by APIs in place of persisted secrets.
	SecretMask = "******"

	defaultHTTPTimeout = 10 * time.Second
)

// Event represents a normalized alert notification payload dispatched across channels.
type Event struct {
	Fingerprint string            `json:"fingerprint"` // 同源告警收敛指纹，如 "NODE_OFFLINE:node_01"
	RuleName    string            `json:"rule_name"`
	Severity    Severity          `json:"severity"`
	Status      string            `json:"status"` // "FIRING" | "RESOLVED"
	Target      string            `json:"target"`
	Summary     string            `json:"summary"`
	Labels      map[string]string `json:"labels"`
	Details     map[string]any    `json:"details"`
	FiredAt     time.Time         `json:"fired_at"`
	ResolvedAt  *time.Time        `json:"resolved_at,omitempty"`
}

// AlertChannel abstracts Feishu, WeCom, DingTalk, generic Webhook, and SMTP Email notification channels.
type AlertChannel interface {
	Type() string // "feishu" | "wecom" | "dingtalk" | "webhook" | "email"
	ValidateConfig() error
	Send(ctx context.Context, event Event) error
}

// ChannelConfig stores channel-specific delivery settings (encrypted at rest via AES-256-GCM).
type ChannelConfig struct {
	// Webhook-based channels (feishu / wecom / dingtalk / webhook).
	WebhookURL string            `json:"webhook_url,omitempty"`
	Secret     string            `json:"secret,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Method     string            `json:"method,omitempty"`

	// SMTP email channel settings.
	SMTPHost     string   `json:"smtp_host,omitempty"`
	SMTPPort     int      `json:"smtp_port,omitempty"`
	SMTPUsername string   `json:"smtp_username,omitempty"`
	SMTPPassword string   `json:"smtp_password,omitempty"`
	From         string   `json:"from,omitempty"`
	To           []string `json:"to,omitempty"`
	UseTLS       bool     `json:"use_tls,omitempty"`
}

// MaskConfig returns a copy of cfg with sensitive credentials replaced by "******".
func MaskConfig(cfg ChannelConfig) ChannelConfig {
	out := cfg
	if strings.TrimSpace(out.Secret) != "" {
		out.Secret = SecretMask
	}
	if strings.TrimSpace(out.SMTPPassword) != "" {
		out.SMTPPassword = SecretMask
	}
	if len(cfg.Headers) > 0 {
		out.Headers = make(map[string]string, len(cfg.Headers))
		for k, v := range cfg.Headers {
			lower := strings.ToLower(k)
			if strings.Contains(lower, "auth") || strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "key") {
				if strings.TrimSpace(v) != "" {
					out.Headers[k] = SecretMask
					continue
				}
			}
			out.Headers[k] = v
		}
	}
	if len(cfg.To) > 0 {
		out.To = append([]string(nil), cfg.To...)
	}
	return out
}

// MergeMaskedSecrets preserves existing secret values whenever incoming contains "******".
func MergeMaskedSecrets(incoming, existing ChannelConfig) ChannelConfig {
	out := incoming
	if out.Secret == SecretMask {
		out.Secret = existing.Secret
	}
	if out.SMTPPassword == SecretMask {
		out.SMTPPassword = existing.SMTPPassword
	}
	if len(out.Headers) > 0 && len(existing.Headers) > 0 {
		merged := make(map[string]string, len(out.Headers))
		maps.Copy(merged, out.Headers)
		for k, v := range merged {
			if v == SecretMask {
				if prev, ok := existing.Headers[k]; ok {
					merged[k] = prev
				}
			}
		}
		out.Headers = merged
	}
	return out
}

// EmailSendFunc allows injecting custom SMTP transport in unit tests.
type EmailSendFunc func(ctx context.Context, cfg ChannelConfig, rawMsg []byte) error

// FactoryOptions supplies optional test/runtime overrides when constructing AlertChannel instances.
type FactoryOptions struct {
	HTTPClient  *http.Client
	NowFunc     func() time.Time
	EmailSender EmailSendFunc
}

// DefaultTemplateBody is used when a channel has no custom Go text/template configured.
const DefaultTemplateBody = `[{{.Status}}][{{.Severity}}] {{.RuleName}}
目标: {{.Target}}
摘要: {{.Summary}}
指纹: {{.Fingerprint}}
触发时间: {{formatTime .FiredAt}}{{if .ResolvedAt}}
恢复时间: {{formatTime .ResolvedAt}}{{end}}`

var templateFuncs = template.FuncMap{
	"upper": strings.ToUpper,
	"lower": strings.ToLower,
	"formatTime": func(v any) string {
		switch t := v.(type) {
		case time.Time:
			if t.IsZero() {
				return "-"
			}
			return t.Format("2006-01-02 15:04:05")
		case *time.Time:
			if t == nil || t.IsZero() {
				return "-"
			}
			return t.Format("2006-01-02 15:04:05")
		default:
			return fmt.Sprint(v)
		}
	},
	"json": func(v any) string {
		raw, err := json.Marshal(v)
		if err != nil {
			return "{}"
		}
		return string(raw)
	},
}

// ValidateTemplate parses templateBody (if non-empty) to ensure it is a valid Go text/template.
func ValidateTemplate(templateBody string) error {
	if strings.TrimSpace(templateBody) == "" {
		return nil
	}
	_, err := template.New("alert").Funcs(templateFuncs).Parse(templateBody)
	return err
}

// RenderTemplate renders templateBody (or DefaultTemplateBody when empty) with event data.
func RenderTemplate(templateBody string, event Event) (string, error) {
	body := strings.TrimSpace(templateBody)
	if body == "" {
		body = DefaultTemplateBody
	}
	tmpl, err := template.New("alert").Funcs(templateFuncs).Parse(body)
	if err != nil {
		return "", fmt.Errorf("parse alert template: %w", err)
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, event); err != nil {
		return "", fmt.Errorf("execute alert template: %w", err)
	}
	return buf.String(), nil
}

// NewChannel instantiates an AlertChannel by type name.
func NewChannel(channelType string, cfg ChannelConfig, templateBody string, opts FactoryOptions) (AlertChannel, error) {
	if err := ValidateTemplate(templateBody); err != nil {
		return nil, fmt.Errorf("invalid template_body: %w", err)
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	nowFn := opts.NowFunc
	if nowFn == nil {
		nowFn = time.Now
	}

	switch strings.ToLower(strings.TrimSpace(channelType)) {
	case TypeFeishu:
		return &FeishuChannel{cfg: cfg, templateBody: templateBody, client: httpClient, nowFunc: nowFn}, nil
	case TypeWeCom:
		return &WeComChannel{cfg: cfg, templateBody: templateBody, client: httpClient}, nil
	case TypeDingTalk:
		return &DingTalkChannel{cfg: cfg, templateBody: templateBody, client: httpClient, nowFunc: nowFn}, nil
	case TypeWebhook:
		return &WebhookChannel{cfg: cfg, templateBody: templateBody, client: httpClient}, nil
	case TypeEmail:
		sender := opts.EmailSender
		if sender == nil {
			sender = defaultSMTPSend
		}
		return &EmailChannel{cfg: cfg, templateBody: templateBody, sendFn: sender}, nil
	default:
		return nil, fmt.Errorf("alert: unsupported channel type %q (allowed: feishu, wecom, dingtalk, webhook, email)", channelType)
	}
}

func validateHTTPURL(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("webhook_url is required")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid webhook_url %q", raw)
	}
	return nil
}

func postJSON(ctx context.Context, client *http.Client, method, targetURL string, payload []byte, headers map[string]string) error {
	if strings.TrimSpace(method) == "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("http send failed: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// --- 1. Feishu (飞书) ---

// SignFeishu computes the official Feishu Custom Bot HMAC-SHA256 signature.
func SignFeishu(timestampSec int64, secret string) string {
	stringToSign := fmt.Sprintf("%d\n%s", timestampSec, secret)
	mac := hmac.New(sha256.New, []byte(stringToSign))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

type FeishuChannel struct {
	cfg          ChannelConfig
	templateBody string
	client       *http.Client
	nowFunc      func() time.Time
}

func (c *FeishuChannel) Type() string { return TypeFeishu }

func (c *FeishuChannel) ValidateConfig() error {
	return validateHTTPURL(c.cfg.WebhookURL)
}

func (c *FeishuChannel) Send(ctx context.Context, event Event) error {
	if err := c.ValidateConfig(); err != nil {
		return err
	}
	text, err := RenderTemplate(c.templateBody, event)
	if err != nil {
		return err
	}
	body := map[string]any{
		"msg_type": "text",
		"content": map[string]string{
			"text": text,
		},
	}
	if secret := strings.TrimSpace(c.cfg.Secret); secret != "" {
		ts := c.nowFunc().Unix()
		body["timestamp"] = fmt.Sprintf("%d", ts)
		body["sign"] = SignFeishu(ts, secret)
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return postJSON(ctx, c.client, http.MethodPost, c.cfg.WebhookURL, raw, c.cfg.Headers)
}

// --- 2. WeCom (企业微信) ---

type WeComChannel struct {
	cfg          ChannelConfig
	templateBody string
	client       *http.Client
}

func (c *WeComChannel) Type() string { return TypeWeCom }

func (c *WeComChannel) ValidateConfig() error {
	return validateHTTPURL(c.cfg.WebhookURL)
}

func (c *WeComChannel) Send(ctx context.Context, event Event) error {
	if err := c.ValidateConfig(); err != nil {
		return err
	}
	text, err := RenderTemplate(c.templateBody, event)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]string{
			"content": text,
		},
	})
	if err != nil {
		return err
	}
	return postJSON(ctx, c.client, http.MethodPost, c.cfg.WebhookURL, raw, c.cfg.Headers)
}

// --- 3. DingTalk (钉钉，支持 HMAC-SHA256 加签) ---

// SignDingTalk computes the official DingTalk Robot HMAC-SHA256 base64 signature.
func SignDingTalk(timestampMs int64, secret string) string {
	stringToSign := fmt.Sprintf("%d\n%s", timestampMs, secret)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(stringToSign))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

type DingTalkChannel struct {
	cfg          ChannelConfig
	templateBody string
	client       *http.Client
	nowFunc      func() time.Time
}

func (c *DingTalkChannel) Type() string { return TypeDingTalk }

func (c *DingTalkChannel) ValidateConfig() error {
	return validateHTTPURL(c.cfg.WebhookURL)
}

func (c *DingTalkChannel) Send(ctx context.Context, event Event) error {
	if err := c.ValidateConfig(); err != nil {
		return err
	}
	text, err := RenderTemplate(c.templateBody, event)
	if err != nil {
		return err
	}
	targetURL := strings.TrimSpace(c.cfg.WebhookURL)
	if secret := strings.TrimSpace(c.cfg.Secret); secret != "" {
		u, err := url.Parse(targetURL)
		if err != nil {
			return err
		}
		tsMs := c.nowFunc().UnixMilli()
		q := u.Query()
		q.Set("timestamp", fmt.Sprintf("%d", tsMs))
		q.Set("sign", SignDingTalk(tsMs, secret))
		u.RawQuery = q.Encode()
		targetURL = u.String()
	}

	title := fmt.Sprintf("[%s][%s] %s", event.Status, event.Severity, event.RuleName)
	raw, err := json.Marshal(map[string]any{
		"msgtype": "markdown",
		"markdown": map[string]string{
			"title": title,
			"text":  text,
		},
	})
	if err != nil {
		return err
	}
	return postJSON(ctx, c.client, http.MethodPost, targetURL, raw, c.cfg.Headers)
}

// --- 4. Generic Webhook (通用 Webhook，支持自定义模板与 HMAC-SHA256 签名头) ---

// SignWebhook computes hex-encoded HMAC-SHA256 over raw payload bytes.
func SignWebhook(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

type WebhookChannel struct {
	cfg          ChannelConfig
	templateBody string
	client       *http.Client
}

func (c *WebhookChannel) Type() string { return TypeWebhook }

func (c *WebhookChannel) ValidateConfig() error {
	return validateHTTPURL(c.cfg.WebhookURL)
}

func (c *WebhookChannel) Send(ctx context.Context, event Event) error {
	if err := c.ValidateConfig(); err != nil {
		return err
	}
	rendered, err := RenderTemplate(c.templateBody, event)
	if err != nil {
		return err
	}

	var payload []byte
	if strings.TrimSpace(c.templateBody) != "" && json.Valid([]byte(rendered)) {
		payload = []byte(rendered)
	} else {
		payload, err = json.Marshal(map[string]any{
			"event": event,
			"text":  rendered,
		})
		if err != nil {
			return err
		}
	}

	headers := make(map[string]string, len(c.cfg.Headers)+1)
	maps.Copy(headers, c.cfg.Headers)
	if secret := strings.TrimSpace(c.cfg.Secret); secret != "" {
		headers["X-ServerCenter-Signature-256"] = SignWebhook(payload, secret)
	}

	method := strings.ToUpper(strings.TrimSpace(c.cfg.Method))
	if method == "" {
		method = http.MethodPost
	}
	return postJSON(ctx, c.client, method, c.cfg.WebhookURL, payload, headers)
}

// --- 5. SMTP Email (邮件) ---

type EmailChannel struct {
	cfg          ChannelConfig
	templateBody string
	sendFn       EmailSendFunc
}

func (c *EmailChannel) Type() string { return TypeEmail }

func (c *EmailChannel) ValidateConfig() error {
	if strings.TrimSpace(c.cfg.SMTPHost) == "" {
		return errors.New("smtp_host is required")
	}
	if c.cfg.SMTPPort <= 0 || c.cfg.SMTPPort > 65535 {
		return errors.New("smtp_port must be between 1 and 65535")
	}
	if strings.TrimSpace(c.cfg.From) == "" {
		return errors.New("from address is required")
	}
	if len(c.cfg.To) == 0 {
		return errors.New("at least one recipient in to is required")
	}
	for _, rcpt := range c.cfg.To {
		if strings.TrimSpace(rcpt) == "" {
			return errors.New("empty recipient address in to")
		}
	}
	return nil
}

func (c *EmailChannel) Send(ctx context.Context, event Event) error {
	if err := c.ValidateConfig(); err != nil {
		return err
	}
	body, err := RenderTemplate(c.templateBody, event)
	if err != nil {
		return err
	}
	rawMsg := BuildEmailMessage(c.cfg.From, c.cfg.To, fmt.Sprintf("[%s][%s] %s", event.Status, event.Severity, event.RuleName), body)
	return c.sendFn(ctx, c.cfg, rawMsg)
}

// BuildEmailMessage builds a standard UTF-8 RFC 5322 plain-text email payload.
func BuildEmailMessage(from string, to []string, subject, body string) []byte {
	cleanSubject := strings.NewReplacer("\r", " ", "\n", " ").Replace(subject)
	recipients := append([]string(nil), to...)
	sort.Strings(recipients)
	var b strings.Builder
	b.WriteString("From: " + strings.TrimSpace(from) + "\r\n")
	b.WriteString("To: " + strings.Join(recipients, ", ") + "\r\n")
	b.WriteString("Subject: " + cleanSubject + "\r\n")
	b.WriteString("MIME-Version: 1.0\r\n")
	b.WriteString("Content-Type: text/plain; charset=UTF-8\r\n")
	b.WriteString("\r\n")
	b.WriteString(body)
	return []byte(b.String())
}

func defaultSMTPSend(ctx context.Context, cfg ChannelConfig, rawMsg []byte) error {
	addr := net.JoinHostPort(strings.TrimSpace(cfg.SMTPHost), fmt.Sprintf("%d", cfg.SMTPPort))
	dialer := &net.Dialer{Timeout: defaultHTTPTimeout}

	var (
		conn net.Conn
		err  error
	)
	if cfg.UseTLS && cfg.SMTPPort == 465 {
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    &tls.Config{ServerName: cfg.SMTPHost, MinVersion: tls.VersionTLS12},
		}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return fmt.Errorf("smtp dial %s: %w", addr, err)
	}

	client, err := smtp.NewClient(conn, cfg.SMTPHost)
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("smtp new client: %w", err)
	}
	defer client.Close()

	if cfg.UseTLS && cfg.SMTPPort != 465 {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(&tls.Config{ServerName: cfg.SMTPHost, MinVersion: tls.VersionTLS12}); err != nil {
				return fmt.Errorf("smtp starttls: %w", err)
			}
		}
	}

	if strings.TrimSpace(cfg.SMTPUsername) != "" {
		auth := smtp.PlainAuth("", cfg.SMTPUsername, cfg.SMTPPassword, cfg.SMTPHost)
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth: %w", err)
		}
	}

	if err := client.Mail(strings.TrimSpace(cfg.From)); err != nil {
		return fmt.Errorf("smtp MAIL FROM: %w", err)
	}
	for _, rcpt := range cfg.To {
		if err := client.Rcpt(strings.TrimSpace(rcpt)); err != nil {
			return fmt.Errorf("smtp RCPT TO %s: %w", rcpt, err)
		}
	}
	wc, err := client.Data()
	if err != nil {
		return fmt.Errorf("smtp DATA: %w", err)
	}
	if _, err := wc.Write(rawMsg); err != nil {
		_ = wc.Close()
		return fmt.Errorf("smtp write body: %w", err)
	}
	if err := wc.Close(); err != nil {
		return fmt.Errorf("smtp close data: %w", err)
	}
	return client.Quit()
}
