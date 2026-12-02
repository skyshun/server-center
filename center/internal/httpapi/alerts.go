package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/alertengine"
	"server-center/center/internal/audit"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
	"server-center/pkg/alert"
)

// --- Alert Channels ---

type alertChannelPayload struct {
	Name         string              `json:"name"`
	Type         string              `json:"type"`
	Config       alert.ChannelConfig `json:"config"`
	TemplateBody string              `json:"template_body"`
	Enabled      *bool               `json:"enabled"`
}

func (h *handler) listAlertChannels(c *gin.Context) {
	items, err := h.deps.Store.ListAlertChannels(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if h.deps.AlertEngine != nil {
		for i := range items {
			h.deps.AlertEngine.HydrateChannelMasked(&items[i])
		}
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

func (h *handler) createAlertChannel(c *gin.Context) {
	if h.deps.AlertEngine == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "alert engine not configured"})
		return
	}
	var req alertChannelPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	req.Type = strings.ToLower(strings.TrimSpace(req.Type))
	if req.Name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}
	if err := h.deps.AlertEngine.ValidateChannel(req.Type, req.Config, req.TemplateBody); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	encCfg, err := h.deps.AlertEngine.EncryptChannelConfig(req.Config)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encrypt channel config failed"})
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	ch := &model.AlertChannel{
		Name:                req.Name,
		Type:                req.Type,
		EncryptedConfigJSON: encCfg,
		TemplateBody:        req.TemplateBody,
		Enabled:             enabled,
	}
	if err := h.deps.Store.CreateAlertChannel(c.Request.Context(), ch); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	h.deps.AlertEngine.HydrateChannelMasked(ch)
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "ALERT",
		Action:        "ALERT_CHANNEL_CREATE",
		TargetSummary: fmt.Sprintf("channel:%s (%s)", ch.Name, ch.Type),
		After:         ch,
	})
	c.JSON(http.StatusCreated, gin.H{"channel": ch})
}

func (h *handler) updateAlertChannel(c *gin.Context) {
	if h.deps.AlertEngine == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "alert engine not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid channel id"})
		return
	}
	existing, err := h.deps.Store.GetAlertChannel(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "alert channel not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var req alertChannelPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		req.Name = existing.Name
	}
	req.Type = strings.ToLower(strings.TrimSpace(req.Type))
	if req.Type == "" {
		req.Type = existing.Type
	}

	prevCfg, decErr := h.deps.AlertEngine.DecryptChannelConfig(existing.EncryptedConfigJSON)
	mergedCfg := req.Config
	if decErr == nil {
		mergedCfg = alert.MergeMaskedSecrets(req.Config, prevCfg)
	}
	if err := h.deps.AlertEngine.ValidateChannel(req.Type, mergedCfg, req.TemplateBody); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	encCfg, err := h.deps.AlertEngine.EncryptChannelConfig(mergedCfg)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encrypt channel config failed"})
		return
	}
	enabled := existing.Enabled
	if req.Enabled != nil {
		enabled = *req.Enabled
	}

	ch := &model.AlertChannel{
		ID:                  id,
		Name:                req.Name,
		Type:                req.Type,
		EncryptedConfigJSON: encCfg,
		TemplateBody:        req.TemplateBody,
		Enabled:             enabled,
	}
	if err := h.deps.Store.UpdateAlertChannel(c.Request.Context(), ch); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	before := *existing
	h.deps.AlertEngine.HydrateChannelMasked(&before)
	h.deps.AlertEngine.HydrateChannelMasked(ch)
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "ALERT",
		Action:        "ALERT_CHANNEL_UPDATE",
		TargetSummary: fmt.Sprintf("channel:%s (#%d)", ch.Name, ch.ID),
		Before:        &before,
		After:         ch,
	})
	c.JSON(http.StatusOK, gin.H{"channel": ch})
}

func (h *handler) deleteAlertChannel(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid channel id"})
		return
	}
	if err := h.deps.Store.DeleteAlertChannel(c.Request.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "alert channel not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"deleted": true, "id": id})
}

func (h *handler) testAlertChannel(c *gin.Context) {
	if h.deps.AlertEngine == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "alert engine not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid channel id"})
		return
	}
	if err := h.deps.AlertEngine.SendTestChannel(c.Request.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "alert channel not found"})
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"ok": false, "error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "message": "test notification sent"})
}

// --- Alert Rules ---

type alertRulePayload struct {
	Name        string                  `json:"name"`
	TargetType  string                  `json:"target_type"`
	Condition   model.AlertCondition    `json:"condition"`
	CooldownSec int                     `json:"cooldown_sec"`
	MuteWindows []model.AlertMuteWindow `json:"mute_windows"`
	ChannelIDs  []uint64                `json:"channel_ids"`
	Enabled     *bool                   `json:"enabled"`
}

func (h *handler) listAlertRules(c *gin.Context) {
	items, err := h.deps.Store.ListAlertRules(c.Request.Context(), c.Query("target_type"), false)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

func (h *handler) createAlertRule(c *gin.Context) {
	var req alertRulePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	rule := &model.AlertRule{
		Name:        req.Name,
		TargetType:  req.TargetType,
		Condition:   req.Condition,
		CooldownSec: req.CooldownSec,
		MuteWindows: req.MuteWindows,
		ChannelIDs:  req.ChannelIDs,
		Enabled:     enabled,
	}
	if err := alertengine.ValidateRule(rule); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if err := h.deps.Store.CreateAlertRule(c.Request.Context(), rule); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "ALERT",
		Action:        "ALERT_RULE_CREATE",
		TargetSummary: fmt.Sprintf("rule:%s (#%d)", rule.Name, rule.ID),
		After:         rule,
	})
	c.JSON(http.StatusCreated, gin.H{"rule": rule})
}

func (h *handler) updateAlertRule(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid rule id"})
		return
	}
	existing, err := h.deps.Store.GetAlertRule(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "alert rule not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	var req alertRulePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	enabled := existing.Enabled
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	rule := &model.AlertRule{
		ID:          id,
		Name:        req.Name,
		TargetType:  req.TargetType,
		Condition:   req.Condition,
		CooldownSec: req.CooldownSec,
		MuteWindows: req.MuteWindows,
		ChannelIDs:  req.ChannelIDs,
		Enabled:     enabled,
	}
	if err := alertengine.ValidateRule(rule); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if err := h.deps.Store.UpdateAlertRule(c.Request.Context(), rule); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "ALERT",
		Action:        "ALERT_RULE_UPDATE",
		TargetSummary: fmt.Sprintf("rule:%s (#%d)", rule.Name, rule.ID),
		Before:        existing,
		After:         rule,
	})
	c.JSON(http.StatusOK, gin.H{"rule": rule})
}

type toggleAlertRuleRequest struct {
	Enabled bool `json:"enabled"`
}

func (h *handler) toggleAlertRule(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid rule id"})
		return
	}
	var req toggleAlertRuleRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	rule, err := h.deps.Store.SetAlertRuleEnabled(c.Request.Context(), id, req.Enabled)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "alert rule not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"rule": rule})
}

func (h *handler) deleteAlertRule(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid rule id"})
		return
	}
	if err := h.deps.Store.DeleteAlertRule(c.Request.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "alert rule not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"deleted": true, "id": id})
}

// --- Alert Events ---

func (h *handler) listAlertEvents(c *gin.Context) {
	filter := store.AlertEventFilter{
		Status:      c.Query("status"),
		Severity:    c.Query("severity"),
		TargetType:  c.Query("target_type"),
		Fingerprint: c.Query("fingerprint"),
	}
	if raw := strings.TrimSpace(c.Query("rule_id")); raw != "" {
		if id, err := strconv.ParseUint(raw, 10, 64); err == nil {
			filter.RuleID = id
		}
	}
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			filter.Limit = n
		}
	}
	if raw := strings.TrimSpace(c.Query("offset")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			filter.Offset = n
		}
	}

	items, total, err := h.deps.Store.ListAlertEvents(c.Request.Context(), filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total})
}

func (h *handler) resolveAlertEvent(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid event id"})
		return
	}
	ev, err := h.deps.Store.ResolveAlertEvent(c.Request.Context(), id, time.Now())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "alert event not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if h.deps.Hub != nil {
		h.deps.Hub.Publish("alert.resolved", ev)
	}
	c.JSON(http.StatusOK, gin.H{"event": ev})
}
