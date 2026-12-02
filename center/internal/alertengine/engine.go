package alertengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
	"server-center/pkg/alert"
	"server-center/pkg/crypto"
)

const defaultCooldownSec = 600

// Options configures AlertEngine runtime dependencies and optional test overrides.
type Options struct {
	Store       *store.Store
	Hub         *eventhub.Hub
	MasterKey   string
	Logger      *log.Logger
	HTTPClient  *http.Client
	EmailSender alert.EmailSendFunc
	NowFunc     func() time.Time
}

// Engine evaluates monitoring signals against configured AlertRules, enforces
// sustained duration windows, fingerprint cooldown convergence, and maintenance mute
// windows, persists AlertEvents, broadcasts SSE updates, and dispatches AlertChannels.
type Engine struct {
	store       *store.Store
	hub         *eventhub.Hub
	masterKey   string
	logger      *log.Logger
	httpClient  *http.Client
	emailSender alert.EmailSendFunc
	nowFunc     func() time.Time

	mu           sync.Mutex
	pendingSince map[string]time.Time
	lastNotified map[string]time.Time
}

// New creates a configured AlertEngine.
func New(opts Options) *Engine {
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}
	nowFn := opts.NowFunc
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Engine{
		store:        opts.Store,
		hub:          opts.Hub,
		masterKey:    opts.MasterKey,
		logger:       logger,
		httpClient:   opts.HTTPClient,
		emailSender:  opts.EmailSender,
		nowFunc:      nowFn,
		pendingSince: make(map[string]time.Time),
		lastNotified: make(map[string]time.Time),
	}
}

// MasterKey returns the AES-256-GCM encryption key used for channel secrets.
func (e *Engine) MasterKey() string {
	return e.masterKey
}

// EncryptChannelConfig encrypts an alert.ChannelConfig as AES-256-GCM ciphertext.
func (e *Engine) EncryptChannelConfig(cfg alert.ChannelConfig) (string, error) {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return "", err
	}
	return crypto.EncryptString(e.masterKey, string(raw))
}

// DecryptChannelConfig decrypts a stored channel's AES-256-GCM config payload.
func (e *Engine) DecryptChannelConfig(encrypted string) (alert.ChannelConfig, error) {
	var cfg alert.ChannelConfig
	plain, err := crypto.DecryptString(e.masterKey, encrypted)
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal([]byte(plain), &cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// HydrateChannelMasked populates ch.Config with secret-masked values for API responses.
func (e *Engine) HydrateChannelMasked(ch *model.AlertChannel) {
	if ch == nil || ch.EncryptedConfigJSON == "" {
		return
	}
	cfg, err := e.DecryptChannelConfig(ch.EncryptedConfigJSON)
	if err != nil {
		return
	}
	masked := alert.MaskConfig(cfg)
	ch.Config = &masked
}

// ValidateChannel validates channel type, config fields, and Go text/template syntax.
func (e *Engine) ValidateChannel(channelType string, cfg alert.ChannelConfig, templateBody string) error {
	ch, err := alert.NewChannel(channelType, cfg, templateBody, alert.FactoryOptions{
		HTTPClient:  e.httpClient,
		EmailSender: e.emailSender,
		NowFunc:     e.nowFunc,
	})
	if err != nil {
		return err
	}
	return ch.ValidateConfig()
}

// SendTestChannel sends a synthetic connectivity test notification through channelID.
func (e *Engine) SendTestChannel(ctx context.Context, channelID uint64) error {
	chModel, err := e.store.GetAlertChannel(ctx, channelID)
	if err != nil {
		return err
	}
	cfg, err := e.DecryptChannelConfig(chModel.EncryptedConfigJSON)
	if err != nil {
		return fmt.Errorf("decrypt channel config: %w", err)
	}
	impl, err := alert.NewChannel(chModel.Type, cfg, chModel.TemplateBody, alert.FactoryOptions{
		HTTPClient:  e.httpClient,
		EmailSender: e.emailSender,
		NowFunc:     e.nowFunc,
	})
	if err != nil {
		return err
	}
	now := e.nowFunc()
	return impl.Send(ctx, alert.Event{
		Fingerprint: fmt.Sprintf("TEST_CHANNEL:%d", channelID),
		RuleName:    "告警渠道连通性测试",
		Severity:    alert.SeverityInfo,
		Status:      model.AlertStatusFiring,
		Target:      chModel.Name,
		Summary:     fmt.Sprintf("Server Center 告警渠道 [%s] (%s) 连通性测试成功", chModel.Name, chModel.Type),
		Labels:      map[string]string{"channel_type": chModel.Type},
		Details:     map[string]any{"channel_id": channelID, "test": true},
		FiredAt:     now,
	})
}

// ValidateRule normalizes defaults and validates an AlertRule before persistence.
func ValidateRule(rule *model.AlertRule) error {
	if rule == nil {
		return errors.New("alert rule payload is required")
	}
	rule.Name = strings.TrimSpace(rule.Name)
	if rule.Name == "" {
		return errors.New("name is required")
	}
	rule.TargetType = strings.ToUpper(strings.TrimSpace(rule.TargetType))
	switch rule.TargetType {
	case model.AlertTargetNodeOffline,
		model.AlertTargetNodeHighLoad,
		model.AlertTargetProcFatal,
		model.AlertTargetCronFailed,
		model.AlertTargetQueueBacklog:
	default:
		return fmt.Errorf("invalid target_type %q", rule.TargetType)
	}

	if rule.CooldownSec <= 0 {
		rule.CooldownSec = defaultCooldownSec
	}
	if rule.Condition.DurationSec < 0 {
		rule.Condition.DurationSec = 0
	}

	switch rule.TargetType {
	case model.AlertTargetNodeHighLoad:
		m := strings.ToLower(strings.TrimSpace(rule.Condition.Metric))
		if m == "" {
			m = "load1"
		}
		switch m {
		case "load1", "cpu_pct", "mem_pct", "disk_pct":
			rule.Condition.Metric = m
		default:
			return fmt.Errorf("invalid high-load metric %q (allowed: load1, cpu_pct, mem_pct, disk_pct)", m)
		}
		if rule.Condition.Threshold <= 0 {
			return errors.New("NODE_HIGH_LOAD requires condition.threshold > 0")
		}
	case model.AlertTargetQueueBacklog:
		if rule.Condition.Threshold <= 0 {
			return errors.New("QUEUE_BACKLOG requires condition.threshold > 0")
		}
	}

	sev := strings.ToUpper(strings.TrimSpace(rule.Condition.Severity))
	if sev == "" {
		switch rule.TargetType {
		case model.AlertTargetNodeOffline, model.AlertTargetProcFatal:
			sev = string(alert.SeverityCritical)
		default:
			sev = string(alert.SeverityWarning)
		}
	}
	switch sev {
	case string(alert.SeverityInfo), string(alert.SeverityWarning), string(alert.SeverityCritical):
		rule.Condition.Severity = sev
	default:
		return fmt.Errorf("invalid severity %q (allowed: INFO, WARN, CRITICAL)", sev)
	}

	for i, w := range rule.MuteWindows {
		if err := validateMuteWindow(w); err != nil {
			return fmt.Errorf("mute_windows[%d]: %w", i, err)
		}
	}
	return nil
}

func validateMuteWindow(w model.AlertMuteWindow) error {
	if strings.TrimSpace(w.Timezone) != "" {
		if _, err := time.LoadLocation(strings.TrimSpace(w.Timezone)); err != nil {
			return fmt.Errorf("invalid timezone %q: %w", w.Timezone, err)
		}
	}
	if strings.TrimSpace(w.StartAt) != "" || strings.TrimSpace(w.EndAt) != "" {
		st, err1 := time.Parse(time.RFC3339, strings.TrimSpace(w.StartAt))
		et, err2 := time.Parse(time.RFC3339, strings.TrimSpace(w.EndAt))
		if err1 != nil || err2 != nil {
			return errors.New("start_at and end_at must be valid RFC3339 timestamps")
		}
		if !et.After(st) {
			return errors.New("end_at must be after start_at")
		}
		return nil
	}
	if _, err := parseHHMM(w.StartTime); err != nil {
		return fmt.Errorf("start_time: %w", err)
	}
	if _, err := parseHHMM(w.EndTime); err != nil {
		return fmt.Errorf("end_time: %w", err)
	}
	for _, d := range w.Days {
		if d < 0 || d > 6 {
			return fmt.Errorf("day %d out of range [0..6]", d)
		}
	}
	return nil
}

func parseHHMM(raw string) (int, error) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("expected HH:MM, got %q", raw)
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, fmt.Errorf("invalid HH:MM value %q", raw)
	}
	return h*60 + m, nil
}

// IsMuted reports whether now falls inside any configured maintenance mute window.
func IsMuted(windows []model.AlertMuteWindow, now time.Time) bool {
	for _, w := range windows {
		if matchMuteWindow(w, now) {
			return true
		}
	}
	return false
}

func matchMuteWindow(w model.AlertMuteWindow, now time.Time) bool {
	if strings.TrimSpace(w.StartAt) != "" && strings.TrimSpace(w.EndAt) != "" {
		st, err1 := time.Parse(time.RFC3339, strings.TrimSpace(w.StartAt))
		et, err2 := time.Parse(time.RFC3339, strings.TrimSpace(w.EndAt))
		if err1 == nil && err2 == nil {
			return !now.Before(st) && now.Before(et)
		}
		return false
	}

	startMin, err1 := parseHHMM(w.StartTime)
	endMin, err2 := parseHHMM(w.EndTime)
	if err1 != nil || err2 != nil {
		return false
	}

	t := now
	if tz := strings.TrimSpace(w.Timezone); tz != "" {
		if loc, err := time.LoadLocation(tz); err == nil {
			t = now.In(loc)
		}
	}
	curMin := t.Hour()*60 + t.Minute()
	today := int(t.Weekday())

	dayAllowed := func(d int) bool {
		return len(w.Days) == 0 || slices.Contains(w.Days, d)
	}

	if startMin == endMin {
		return dayAllowed(today)
	}
	if startMin < endMin {
		return dayAllowed(today) && curMin >= startMin && curMin < endMin
	}
	// Overnight window (e.g. 23:00 -> 06:00).
	if curMin >= startMin {
		return dayAllowed(today)
	}
	if curMin < endMin {
		yesterday := (today + 6) % 7
		return dayAllowed(yesterday)
	}
	return false
}

// --- Rule Evaluators ---

// EvaluateNodeOffline evaluates NODE_OFFLINE rules when a node's heartbeat times out.
func (e *Engine) EvaluateNodeOffline(ctx context.Context, node *model.Node) {
	if node == nil {
		return
	}
	rules, err := e.store.ListAlertRules(ctx, model.AlertTargetNodeOffline, true)
	if err != nil || len(rules) == 0 {
		return
	}
	fp := fmt.Sprintf("NODE_OFFLINE:%s", node.ID)
	for i := range rules {
		rule := &rules[i]
		if !nodeMatchesCondition(rule.Condition, node) {
			continue
		}
		e.handleConditionState(ctx, rule, fp, true, nodeDisplayName(node),
			fmt.Sprintf("节点 %s (%s) 心跳超时离线", nodeDisplayName(node), node.ID),
			node.Labels,
			map[string]any{
				"node_id":           node.ID,
				"hostname":          node.Hostname,
				"primary_ip":        node.PrimaryIP,
				"last_heartbeat_at": node.LastHeartbeatAt,
			},
		)
	}
}

// EvaluateNodeOnline resolves open NODE_OFFLINE alerts when a node reconnects.
func (e *Engine) EvaluateNodeOnline(ctx context.Context, node *model.Node) {
	if node == nil {
		return
	}
	rules, err := e.store.ListAlertRules(ctx, model.AlertTargetNodeOffline, true)
	if err != nil || len(rules) == 0 {
		return
	}
	fp := fmt.Sprintf("NODE_OFFLINE:%s", node.ID)
	for i := range rules {
		rule := &rules[i]
		if !nodeMatchesCondition(rule.Condition, node) {
			continue
		}
		e.handleConditionState(ctx, rule, fp, false, nodeDisplayName(node),
			fmt.Sprintf("节点 %s (%s) 已恢复在线", nodeDisplayName(node), node.ID),
			node.Labels,
			map[string]any{"node_id": node.ID, "hostname": node.Hostname},
		)
	}
}

// EvaluateNodeMetrics evaluates NODE_HIGH_LOAD and PROC_FATAL rules on incoming telemetry snapshots.
func (e *Engine) EvaluateNodeMetrics(ctx context.Context, node *model.Node, snap model.NodeMetricsSnapshot, procs []model.NodeProcess) {
	if node == nil {
		return
	}

	// 1) NODE_HIGH_LOAD
	if loadRules, err := e.store.ListAlertRules(ctx, model.AlertTargetNodeHighLoad, true); err == nil {
		for i := range loadRules {
			rule := &loadRules[i]
			if !nodeMatchesCondition(rule.Condition, node) {
				continue
			}
			metricName, val := extractMetricValue(rule.Condition.Metric, snap)
			fp := fmt.Sprintf("NODE_HIGH_LOAD:%d:%s:%s", rule.ID, node.ID, metricName)
			breached := val >= rule.Condition.Threshold
			summary := fmt.Sprintf("节点 %s 指标 %s=%.2f 超过阈值 %.2f", nodeDisplayName(node), metricName, val, rule.Condition.Threshold)
			if !breached {
				summary = fmt.Sprintf("节点 %s 指标 %s=%.2f 已恢复至阈值 %.2f 以下", nodeDisplayName(node), metricName, val, rule.Condition.Threshold)
			}
			e.handleConditionState(ctx, rule, fp, breached, nodeDisplayName(node), summary, node.Labels, map[string]any{
				"node_id":   node.ID,
				"metric":    metricName,
				"value":     val,
				"threshold": rule.Condition.Threshold,
			})
		}
	}

	// 2) PROC_FATAL
	if len(procs) == 0 {
		return
	}
	procRules, err := e.store.ListAlertRules(ctx, model.AlertTargetProcFatal, true)
	if err != nil || len(procRules) == 0 {
		return
	}
	for i := range procRules {
		rule := &procRules[i]
		if !nodeMatchesCondition(rule.Condition, node) {
			continue
		}
		pattern := strings.TrimSpace(rule.Condition.ProcessPattern)
		for _, p := range procs {
			if pattern != "" && !strings.Contains(strings.ToLower(p.Name), strings.ToLower(pattern)) {
				continue
			}
			fp := fmt.Sprintf("PROC_FATAL:%s:%s:%s", node.ID, p.Driver, p.Name)
			switch strings.ToUpper(p.State) {
			case "FATAL":
				e.handleConditionState(ctx, rule, fp, true,
					fmt.Sprintf("%s/%s", nodeDisplayName(node), p.Name),
					fmt.Sprintf("节点 %s 进程 %s (%s) 进入 FATAL 异常状态", nodeDisplayName(node), p.Name, p.Driver),
					node.Labels,
					map[string]any{
						"node_id":     node.ID,
						"driver":      p.Driver,
						"process":     p.Name,
						"state":       p.State,
						"description": p.Description,
					},
				)
			case "RUNNING":
				e.handleConditionState(ctx, rule, fp, false,
					fmt.Sprintf("%s/%s", nodeDisplayName(node), p.Name),
					fmt.Sprintf("节点 %s 进程 %s (%s) 已恢复 RUNNING", nodeDisplayName(node), p.Name, p.Driver),
					node.Labels,
					map[string]any{
						"node_id": node.ID,
						"driver":  p.Driver,
						"process": p.Name,
						"state":   p.State,
					},
				)
			}
		}
	}
}

// EvaluateCronRun evaluates CRON_FAILED rules when a CronJobRun completes (FAILED/TIMEOUT -> fire, SUCCEEDED -> resolve).
func (e *Engine) EvaluateCronRun(ctx context.Context, run *model.CronJobRun) {
	if run == nil {
		return
	}
	st := strings.ToUpper(strings.TrimSpace(run.Status))
	if st != "FAILED" && st != "TIMEOUT" && st != "SUCCEEDED" {
		return
	}

	rules, err := e.store.ListAlertRules(ctx, model.AlertTargetCronFailed, true)
	if err != nil || len(rules) == 0 {
		return
	}

	var node *model.Node
	if run.NodeID != "" {
		node, _ = e.store.GetNode(ctx, run.NodeID)
	}

	fp := fmt.Sprintf("CRON_FAILED:%d:%s", run.JobID, run.NodeID)
	target := fmt.Sprintf("cron#%d@%s", run.JobID, run.NodeID)
	var labels map[string]string
	if node != nil {
		labels = node.Labels
	}

	for i := range rules {
		rule := &rules[i]
		if len(rule.Condition.JobIDs) > 0 && !slices.Contains(rule.Condition.JobIDs, run.JobID) {
			continue
		}
		if node != nil && !nodeMatchesCondition(rule.Condition, node) {
			continue
		}

		includeTimeout := true
		if rule.Condition.IncludeTimeout != nil {
			includeTimeout = *rule.Condition.IncludeTimeout
		}

		if st == "SUCCEEDED" {
			e.handleConditionState(ctx, rule, fp, false, target,
				fmt.Sprintf("定时任务 #%d 在节点 %s 执行已恢复成功 (run=%s)", run.JobID, run.NodeID, run.RunUUID),
				labels,
				map[string]any{"job_id": run.JobID, "node_id": run.NodeID, "run_uuid": run.RunUUID, "status": st},
			)
			continue
		}

		if st == "TIMEOUT" && !includeTimeout {
			continue
		}

		e.handleConditionState(ctx, rule, fp, true, target,
			fmt.Sprintf("定时任务 #%d 在节点 %s 执行%s (exit=%d, run=%s): %s", run.JobID, run.NodeID, st, run.ExitCode, run.RunUUID, run.ErrorMsg),
			labels,
			map[string]any{
				"job_id":       run.JobID,
				"node_id":      run.NodeID,
				"run_uuid":     run.RunUUID,
				"trigger_type": run.TriggerType,
				"status":       st,
				"exit_code":    run.ExitCode,
				"error_msg":    run.ErrorMsg,
			},
		)
	}
}

// EvaluateQueueBacklog evaluates QUEUE_BACKLOG rules for a queue depth observation.
func (e *Engine) EvaluateQueueBacklog(ctx context.Context, queueName string, depth int64, labels map[string]string) {
	queueName = strings.TrimSpace(queueName)
	if queueName == "" {
		return
	}
	rules, err := e.store.ListAlertRules(ctx, model.AlertTargetQueueBacklog, true)
	if err != nil || len(rules) == 0 {
		return
	}
	for i := range rules {
		rule := &rules[i]
		pat := strings.TrimSpace(rule.Condition.QueuePattern)
		if pat != "" && !strings.Contains(strings.ToLower(queueName), strings.ToLower(pat)) {
			continue
		}
		fp := fmt.Sprintf("QUEUE_BACKLOG:%d:%s", rule.ID, queueName)
		breached := float64(depth) >= rule.Condition.Threshold
		summary := fmt.Sprintf("队列 %s 积压深度 %d 超过阈值 %.0f", queueName, depth, rule.Condition.Threshold)
		if !breached {
			summary = fmt.Sprintf("队列 %s 积压深度 %d 已恢复至阈值 %.0f 以下", queueName, depth, rule.Condition.Threshold)
		}
		e.handleConditionState(ctx, rule, fp, breached, queueName, summary, labels, map[string]any{
			"queue":     queueName,
			"depth":     depth,
			"threshold": rule.Condition.Threshold,
		})
	}
}

// --- Convergence State Machine ---

func (e *Engine) handleConditionState(
	ctx context.Context,
	rule *model.AlertRule,
	fingerprint string,
	breached bool,
	target string,
	summary string,
	labels map[string]string,
	details map[string]any,
) {
	now := e.nowFunc()
	stateKey := fmt.Sprintf("%d|%s", rule.ID, fingerprint)

	if !breached {
		e.mu.Lock()
		delete(e.pendingSince, stateKey)
		delete(e.lastNotified, stateKey)
		e.mu.Unlock()

		resolved, err := e.store.ResolveOpenAlertEvents(ctx, rule.ID, fingerprint, now)
		if err != nil || len(resolved) == 0 {
			return
		}
		if e.hub != nil {
			e.hub.Publish("alert.resolved", resolved[0])
		}
		// Only send RESOLVED notification if the resolved incident was actually FIRING (not SILENCED).
		if resolved[0].Status == model.AlertStatusResolved && !IsMuted(rule.MuteWindows, now) {
			resolvedAt := now
			e.dispatchToChannels(ctx, rule.ChannelIDs, alert.Event{
				Fingerprint: fingerprint,
				RuleName:    rule.Name,
				Severity:    alert.Severity(rule.Condition.Severity),
				Status:      model.AlertStatusResolved,
				Target:      target,
				Summary:     summary,
				Labels:      labels,
				Details:     details,
				FiredAt:     resolved[0].FiredAt,
				ResolvedAt:  &resolvedAt,
			})
		}
		return
	}

	// Sustained duration gate (duration_sec > 0).
	if rule.Condition.DurationSec > 0 {
		e.mu.Lock()
		firstSeen, ok := e.pendingSince[stateKey]
		if !ok {
			e.pendingSince[stateKey] = now
			e.mu.Unlock()
			return
		}
		elapsed := now.Sub(firstSeen)
		e.mu.Unlock()
		if elapsed < time.Duration(rule.Condition.DurationSec)*time.Second {
			return
		}
	}

	// Fingerprint cooldown convergence check (memory + cold-start DB lookup).
	cooldown := time.Duration(rule.CooldownSec) * time.Second
	if cooldown <= 0 {
		cooldown = defaultCooldownSec * time.Second
	}

	e.mu.Lock()
	lastTime, inMem := e.lastNotified[stateKey]
	if !inMem {
		e.mu.Unlock()
		if latest, err := e.store.FindLatestAlertEventByFingerprint(ctx, rule.ID, fingerprint); err == nil {
			if latest.Status == model.AlertStatusFiring || latest.Status == model.AlertStatusSilenced {
				lastTime = latest.FiredAt
				inMem = true
			}
		}
		e.mu.Lock()
		if inMem {
			if prev, exists := e.lastNotified[stateKey]; !exists || lastTime.After(prev) {
				e.lastNotified[stateKey] = lastTime
			} else {
				lastTime = prev
			}
		}
	}
	if inMem && now.Sub(lastTime) < cooldown {
		e.mu.Unlock()
		return
	}
	e.lastNotified[stateKey] = now
	e.mu.Unlock()

	muted := IsMuted(rule.MuteWindows, now)
	status := model.AlertStatusFiring
	sseTopic := "alert.fired"
	if muted {
		status = model.AlertStatusSilenced
		sseTopic = "alert.silenced"
	}

	evModel := &model.AlertEvent{
		RuleID:      rule.ID,
		RuleName:    rule.Name,
		TargetType:  rule.TargetType,
		Fingerprint: fingerprint,
		Severity:    rule.Condition.Severity,
		Status:      status,
		Summary:     summary,
		Details:     details,
		FiredAt:     now,
	}
	if err := e.store.CreateAlertEvent(ctx, evModel); err != nil {
		e.logger.Printf("[alertengine] persist alert event (%s) failed: %v", fingerprint, err)
		return
	}

	if e.hub != nil {
		e.hub.Publish(sseTopic, evModel)
	}
	if muted {
		return
	}

	e.dispatchToChannels(ctx, rule.ChannelIDs, alert.Event{
		Fingerprint: fingerprint,
		RuleName:    rule.Name,
		Severity:    alert.Severity(rule.Condition.Severity),
		Status:      model.AlertStatusFiring,
		Target:      target,
		Summary:     summary,
		Labels:      labels,
		Details:     details,
		FiredAt:     now,
	})
}

func (e *Engine) dispatchToChannels(ctx context.Context, channelIDs []uint64, ev alert.Event) {
	if len(channelIDs) == 0 {
		return
	}
	channels, err := e.store.ListAlertChannelsByIDs(ctx, channelIDs)
	if err != nil || len(channels) == 0 {
		return
	}
	for _, chModel := range channels {
		cfg, decErr := e.DecryptChannelConfig(chModel.EncryptedConfigJSON)
		if decErr != nil {
			e.logger.Printf("[alertengine] decrypt channel %d (%s) failed: %v", chModel.ID, chModel.Name, decErr)
			continue
		}
		impl, err := alert.NewChannel(chModel.Type, cfg, chModel.TemplateBody, alert.FactoryOptions{
			HTTPClient:  e.httpClient,
			EmailSender: e.emailSender,
			NowFunc:     e.nowFunc,
		})
		if err != nil {
			e.logger.Printf("[alertengine] build channel %d (%s) failed: %v", chModel.ID, chModel.Name, err)
			continue
		}
		sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := impl.Send(sendCtx, ev); err != nil {
			e.logger.Printf("[alertengine] send alert %s via channel %d (%s/%s) failed: %v", ev.Fingerprint, chModel.ID, chModel.Name, chModel.Type, err)
		}
		cancel()
	}
}

func nodeMatchesCondition(cond model.AlertCondition, node *model.Node) bool {
	if node == nil {
		return true
	}
	if node.Labels == nil && node.LabelsJSON != "" {
		node.Hydrate()
	}
	if len(cond.NodeIDs) > 0 && !slices.Contains(cond.NodeIDs, node.ID) {
		return false
	}
	for k, v := range cond.NodeLabels {
		if node.Labels[k] != v {
			return false
		}
	}
	return true
}

func extractMetricValue(metric string, snap model.NodeMetricsSnapshot) (string, float64) {
	switch strings.ToLower(strings.TrimSpace(metric)) {
	case "cpu_pct":
		return "cpu_pct", snap.CPUUsagePct
	case "mem_pct":
		return "mem_pct", snap.MemUsagePct
	case "disk_pct":
		return "disk_pct", snap.DiskUsagePct
	default:
		return "load1", snap.Load1
	}
}

func nodeDisplayName(node *model.Node) string {
	if node == nil {
		return ""
	}
	if strings.TrimSpace(node.Name) != "" {
		return node.Name
	}
	return node.ID
}
