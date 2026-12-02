package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/audit"
	"server-center/center/internal/model"
	"server-center/center/internal/rbac"
	"server-center/center/internal/scheduler"
	"server-center/center/internal/store"
)

type cronJobPayload struct {
	Name              string                 `json:"name"`
	GroupName         string                 `json:"group_name"`
	CronExpr          string                 `json:"cron_expr"`
	JobType           string                 `json:"job_type"`
	Command           string                 `json:"command"`
	HTTPMethod        string                 `json:"http_method"`
	HTTPHeaders       map[string]string      `json:"http_headers"`
	HTTPBody          string                 `json:"http_body"`
	WorkDir           string                 `json:"work_dir"`
	RunAsUser         string                 `json:"run_as_user"`
	Env               map[string]string      `json:"env"`
	RouteStrategy     string                 `json:"route_strategy"`
	NodeSelector      model.CronNodeSelector `json:"node_selector"`
	ConcurrencyPolicy string                 `json:"concurrency_policy"`
	TimeoutSec        int32                  `json:"timeout_sec"`
	MaxRetries        int32                  `json:"max_retries"`
	RetryIntervalSec  int32                  `json:"retry_interval_sec"`
	Enabled           *bool                  `json:"enabled"`
}

func (p cronJobPayload) toModel(defaultEnabled bool) *model.CronJob {
	enabled := defaultEnabled
	if p.Enabled != nil {
		enabled = *p.Enabled
	}
	return &model.CronJob{
		Name:              p.Name,
		GroupName:         p.GroupName,
		CronExpr:          p.CronExpr,
		JobType:           p.JobType,
		Command:           p.Command,
		HTTPMethod:        p.HTTPMethod,
		HTTPHeaders:       p.HTTPHeaders,
		HTTPBody:          p.HTTPBody,
		WorkDir:           p.WorkDir,
		RunAsUser:         p.RunAsUser,
		Env:               p.Env,
		RouteStrategy:     p.RouteStrategy,
		NodeSelector:      p.NodeSelector,
		ConcurrencyPolicy: p.ConcurrencyPolicy,
		TimeoutSec:        p.TimeoutSec,
		MaxRetries:        p.MaxRetries,
		RetryIntervalSec:  p.RetryIntervalSec,
		Enabled:           enabled,
	}
}

func (h *handler) listCronJobs(c *gin.Context) {
	filter := store.CronJobFilter{
		GroupName:     c.Query("group"),
		RouteStrategy: c.Query("route_strategy"),
		Keyword:       c.Query("q"),
	}
	if raw := strings.TrimSpace(c.Query("enabled")); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			filter.Enabled = &b
		}
	}

	items, err := h.deps.Store.ListCronJobs(c.Request.Context(), filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	ver, _ := h.deps.Store.GetGlobalCronVersion(c.Request.Context())
	c.JSON(http.StatusOK, gin.H{
		"items":          items,
		"total":          len(items),
		"global_version": ver,
	})
}

func (h *handler) getCronJob(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cron job id"})
		return
	}
	job, err := h.deps.Store.GetCronJob(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"job": job})
}

func (h *handler) createCronJob(c *gin.Context) {
	var req cronJobPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	job := req.toModel(true)
	if err := scheduler.ValidateJob(job); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if !h.authorizeCronSelector(c, rbac.PermCronWrite, "CRON_JOB_CREATE", "cron:"+job.Name, job.NodeSelector) {
		return
	}

	ver, err := h.deps.Store.CreateCronJob(c.Request.Context(), job)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "CRON",
		Action:        "CRON_JOB_CREATE",
		TargetSummary: fmt.Sprintf("cron:%s (#%d)", job.Name, job.ID),
		After:         job,
	})
	if h.deps.Scheduler != nil {
		_ = h.deps.Scheduler.OnJobsChanged(c.Request.Context())
	}
	c.JSON(http.StatusCreated, gin.H{"job": job, "global_version": ver})
}

func (h *handler) updateCronJob(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cron job id"})
		return
	}
	existing, err := h.deps.Store.GetCronJob(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if !h.authorizeCronSelector(c, rbac.PermCronWrite, "CRON_JOB_UPDATE", fmt.Sprintf("cron:%s (#%d)", existing.Name, existing.ID), existing.NodeSelector) {
		return
	}

	var req cronJobPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	job := req.toModel(existing.Enabled)
	job.ID = id
	if err := scheduler.ValidateJob(job); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if !h.authorizeCronSelector(c, rbac.PermCronWrite, "CRON_JOB_UPDATE", fmt.Sprintf("cron:%s (#%d)", job.Name, job.ID), job.NodeSelector) {
		return
	}

	ver, err := h.deps.Store.UpdateCronJob(c.Request.Context(), job)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "CRON",
		Action:        "CRON_JOB_UPDATE",
		TargetSummary: fmt.Sprintf("cron:%s (#%d)", job.Name, job.ID),
		Before:        existing,
		After:         job,
	})
	if h.deps.Scheduler != nil {
		_ = h.deps.Scheduler.OnJobsChanged(c.Request.Context())
	}
	c.JSON(http.StatusOK, gin.H{"job": job, "global_version": ver})
}

type toggleCronJobRequest struct {
	Enabled bool `json:"enabled"`
}

func (h *handler) toggleCronJob(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cron job id"})
		return
	}
	before, err := h.deps.Store.GetCronJob(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if !h.authorizeCronSelector(c, rbac.PermCronWrite, "CRON_JOB_TOGGLE", fmt.Sprintf("cron:%s (#%d)", before.Name, before.ID), before.NodeSelector) {
		return
	}
	var req toggleCronJobRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	job, ver, err := h.deps.Store.SetCronJobEnabled(c.Request.Context(), id, req.Enabled)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "CRON",
		Action:        "CRON_JOB_TOGGLE",
		TargetSummary: fmt.Sprintf("cron:%s (#%d)", job.Name, job.ID),
		Before:        before,
		After:         job,
	})
	if h.deps.Scheduler != nil {
		_ = h.deps.Scheduler.OnJobsChanged(c.Request.Context())
	}
	c.JSON(http.StatusOK, gin.H{"job": job, "global_version": ver})
}

func (h *handler) deleteCronJob(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cron job id"})
		return
	}
	before, err := h.deps.Store.GetCronJob(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if !h.authorizeCronSelector(c, rbac.PermCronWrite, "CRON_JOB_DELETE", fmt.Sprintf("cron:%s (#%d)", before.Name, before.ID), before.NodeSelector) {
		return
	}
	ver, err := h.deps.Store.DeleteCronJob(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "CRON",
		Action:        "CRON_JOB_DELETE",
		TargetSummary: fmt.Sprintf("cron:%s (#%d)", before.Name, before.ID),
		Before:        before,
	})
	if h.deps.Scheduler != nil {
		_ = h.deps.Scheduler.OnJobsChanged(c.Request.Context())
	}
	c.JSON(http.StatusOK, gin.H{"deleted": true, "id": id, "global_version": ver})
}

type triggerCronJobRequest struct {
	NodeIDs []string `json:"node_ids"`
}

func (h *handler) triggerCronJob(c *gin.Context) {
	if h.deps.Scheduler == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cron scheduler not enabled"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cron job id"})
		return
	}
	var req triggerCronJobRequest
	if c.Request.ContentLength > 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}

	if len(req.NodeIDs) > 0 {
		if !h.authorizeNodes(c, rbac.PermCronOperate, "CRON", "CRON_TRIGGER", fmt.Sprintf("cron:#%d (%d nodes)", id, len(req.NodeIDs)), req.NodeIDs) {
			return
		}
	} else if existing, gErr := h.deps.Store.GetCronJob(c.Request.Context(), id); gErr == nil {
		if !h.authorizeCronSelector(c, rbac.PermCronOperate, "CRON_TRIGGER", fmt.Sprintf("cron:%s (#%d)", existing.Name, existing.ID), existing.NodeSelector) {
			return
		}
	}

	operator := ""
	if u := currentUser(c); u != nil {
		operator = u.Username
	}
	res, err := h.deps.Scheduler.TriggerJob(c.Request.Context(), id, req.NodeIDs, operator)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": "cron job not found"})
		case errors.Is(err, scheduler.ErrNoOnlineTargetNodes):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		default:
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		}
		return
	}
	c.JSON(http.StatusAccepted, res)
}

type killCronRequest struct {
	RunUUID string `json:"run_uuid"`
	NodeID  string `json:"node_id"`
}

func (h *handler) killCronJob(c *gin.Context) {
	if h.deps.Scheduler == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cron scheduler not enabled"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cron job id"})
		return
	}
	var req killCronRequest
	if c.Request.ContentLength > 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}

	if strings.TrimSpace(req.NodeID) != "" {
		if !h.authorizeNodes(c, rbac.PermCronOperate, "CRON", "CRON_KILL", fmt.Sprintf("cron:#%d@%s", id, req.NodeID), []string{req.NodeID}) {
			return
		}
	} else if existing, gErr := h.deps.Store.GetCronJob(c.Request.Context(), id); gErr == nil {
		if !h.authorizeCronSelector(c, rbac.PermCronOperate, "CRON_KILL", fmt.Sprintf("cron:%s (#%d)", existing.Name, existing.ID), existing.NodeSelector) {
			return
		}
	}

	operator := ""
	if u := currentUser(c); u != nil {
		operator = u.Username
	}
	task, err := h.deps.Scheduler.KillRun(c.Request.Context(), req.RunUUID, id, req.NodeID, operator)
	if err != nil {
		if errors.Is(err, scheduler.ErrNoActiveRuns) {
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"task": task})
}

func (h *handler) listCronRuns(c *gin.Context) {
	filter := store.CronRunFilter{
		NodeID:      c.Query("node_id"),
		Status:      c.Query("status"),
		TriggerType: c.Query("trigger_type"),
	}
	if raw := strings.TrimSpace(c.Query("job_id")); raw != "" {
		if id, err := strconv.ParseUint(raw, 10, 64); err == nil {
			filter.JobID = id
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

	items, total, err := h.deps.Store.ListCronRuns(c.Request.Context(), filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"items": items,
		"total": total,
	})
}

func (h *handler) getCronRun(c *gin.Context) {
	runUUID := strings.TrimSpace(c.Param("run_uuid"))
	if runUUID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "run_uuid is required"})
		return
	}
	run, err := h.deps.Store.GetCronRunByUUID(c.Request.Context(), runUUID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "cron run not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"run": run})
}

func (h *handler) killCronRun(c *gin.Context) {
	if h.deps.Scheduler == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cron scheduler not enabled"})
		return
	}
	runUUID := strings.TrimSpace(c.Param("run_uuid"))
	if runUUID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "run_uuid is required"})
		return
	}
	var req killCronRequest
	if c.Request.ContentLength > 0 {
		_ = c.ShouldBindJSON(&req)
	}
	targetNodeID := strings.TrimSpace(req.NodeID)
	if targetNodeID == "" {
		if run, rErr := h.deps.Store.GetCronRunByUUID(c.Request.Context(), runUUID); rErr == nil {
			targetNodeID = run.NodeID
		}
	}
	if targetNodeID != "" {
		if !h.authorizeNodes(c, rbac.PermCronOperate, "CRON", "CRON_KILL", fmt.Sprintf("cron-run:%s@%s", runUUID, targetNodeID), []string{targetNodeID}) {
			return
		}
	}
	operator := ""
	if u := currentUser(c); u != nil {
		operator = u.Username
	}
	task, err := h.deps.Scheduler.KillRun(c.Request.Context(), runUUID, 0, req.NodeID, operator)
	if err != nil {
		if errors.Is(err, scheduler.ErrNoActiveRuns) {
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"task": task})
}
