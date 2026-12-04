package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/alertengine"
	"server-center/center/internal/audit"
	"server-center/center/internal/auth"
	"server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/queue"
	"server-center/center/internal/rbac"
	"server-center/center/internal/release"
	"server-center/center/internal/scheduler"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	"server-center/center/ui"
	"server-center/pkg/crypto"
	"server-center/pkg/transport"
	"server-center/pkg/version"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

const ctxUserKey = "auth_user"

// Dependencies bundles Center services required by the HTTP/SSE/WS router.
type Dependencies struct {
	Config         config.Config
	Store          *store.Store
	Auth           *auth.Manager
	OIDC           *auth.OIDCProvider
	Sessions       *session.Manager
	Hub            *eventhub.Hub
	LogBroker      *logbroker.Broker
	Scheduler      *scheduler.Scheduler
	AlertEngine    *alertengine.Engine
	QueueManager   *queue.Manager
	ReleaseManager *release.Manager
	RBAC           *rbac.Enforcer
	Audit          *audit.Recorder
	WSListener     *transport.WSListener
}

// NewRouter constructs the Gin HTTP engine with REST APIs, SSE multiplexers, /grpc-ws tunnel, and SPA embed.
func NewRouter(deps Dependencies) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery(), corsMiddleware())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":       "ok",
			"version":      version.Version,
			"online_nodes": deps.Sessions.OnlineCount(),
			"sse_clients":  deps.Hub.SubscriberCount(),
		})
	})

	// WebSocket-tunneled gRPC ingress for strict L7 reverse proxy fallback.
	if deps.WSListener != nil {
		r.GET("/grpc-ws", func(c *gin.Context) {
			deps.WSListener.ServeHTTP(c.Writer, c.Request)
		})
	}

	h := &handler{deps: deps}

	v1 := r.Group("/api/v1")
	{
		v1.POST("/auth/login", h.login)
		v1.GET("/auth/oidc/config", h.oidcConfigPublic)
		v1.GET("/auth/oidc/login", h.oidcLogin)
		v1.GET("/auth/oidc/callback", h.oidcCallback)
		v1.GET("/releases/:id/download", h.downloadRelease)

		protected := v1.Group("")
		protected.Use(h.authMiddleware(), audit.Middleware(deps.Audit, currentUser))
		{
			protected.GET("/auth/me", h.me)
			protected.GET("/dashboard/summary", h.requirePerm(rbac.PermNodeRead), h.dashboardSummary)

			protected.GET("/nodes", h.requirePerm(rbac.PermNodeRead), h.listNodes)
			protected.GET("/nodes/:id", h.requirePerm(rbac.PermNodeRead), h.getNode)
			protected.PUT("/nodes/:id", h.requirePerm(rbac.PermNodeWrite), h.updateNode)
			protected.DELETE("/nodes/:id", h.requirePerm(rbac.PermNodeWrite), h.deleteNode)

			protected.GET("/bootstrap-tokens", h.requirePerm(rbac.PermTokenRead), h.listBootstrapTokens)
			protected.POST("/bootstrap-tokens", h.requirePerm(rbac.PermTokenWrite), h.createBootstrapToken)
			protected.DELETE("/bootstrap-tokens/:id", h.requirePerm(rbac.PermTokenWrite), h.revokeBootstrapToken)

			protected.GET("/processes", h.requirePerm(rbac.PermProcessRead), h.listProcesses)
			protected.POST("/processes/action", h.requirePerm(rbac.PermProcessOperate), h.dispatchProcessAction)
			protected.POST("/processes/config", h.requirePerm(rbac.PermProcessConfig), h.dispatchProcessConfig)
			protected.GET("/processes/configs", h.requirePerm(rbac.PermProcessRead), h.listProcessConfigs)
			protected.POST("/processes/configs/:id/deploy", h.requirePerm(rbac.PermProcessConfig), h.redeployProcessConfig)
			protected.DELETE("/processes/configs/:id", h.requirePerm(rbac.PermProcessConfig), h.deleteProcessConfig)

			protected.GET("/tasks", h.requirePerm(rbac.PermNodeRead), h.listTasks)
			protected.GET("/tasks/:id", h.requirePerm(rbac.PermNodeRead), h.getTask)

			protected.GET("/cron-jobs", h.requirePerm(rbac.PermCronRead), h.listCronJobs)
			protected.POST("/cron-jobs", h.requirePerm(rbac.PermCronWrite), h.createCronJob)
			protected.GET("/cron-jobs/:id", h.requirePerm(rbac.PermCronRead), h.getCronJob)
			protected.PUT("/cron-jobs/:id", h.requirePerm(rbac.PermCronWrite), h.updateCronJob)
			protected.PATCH("/cron-jobs/:id/toggle", h.requirePerm(rbac.PermCronWrite), h.toggleCronJob)
			protected.DELETE("/cron-jobs/:id", h.requirePerm(rbac.PermCronWrite), h.deleteCronJob)
			protected.POST("/cron-jobs/:id/trigger", h.requirePerm(rbac.PermCronOperate), h.triggerCronJob)
			protected.POST("/cron-jobs/:id/kill", h.requirePerm(rbac.PermCronOperate), h.killCronJob)

			protected.GET("/cron-runs", h.requirePerm(rbac.PermCronRead), h.listCronRuns)
			protected.GET("/cron-runs/:run_uuid", h.requirePerm(rbac.PermCronRead), h.getCronRun)
			protected.POST("/cron-runs/:run_uuid/kill", h.requirePerm(rbac.PermCronOperate), h.killCronRun)

			protected.GET("/alert-channels", h.requirePerm(rbac.PermAlertRead), h.listAlertChannels)
			protected.POST("/alert-channels", h.requirePerm(rbac.PermAlertWrite), h.createAlertChannel)
			protected.PUT("/alert-channels/:id", h.requirePerm(rbac.PermAlertWrite), h.updateAlertChannel)
			protected.DELETE("/alert-channels/:id", h.requirePerm(rbac.PermAlertWrite), h.deleteAlertChannel)
			protected.POST("/alert-channels/:id/test", h.requirePerm(rbac.PermAlertWrite), h.testAlertChannel)

			protected.GET("/alert-rules", h.requirePerm(rbac.PermAlertRead), h.listAlertRules)
			protected.POST("/alert-rules", h.requirePerm(rbac.PermAlertWrite), h.createAlertRule)
			protected.PUT("/alert-rules/:id", h.requirePerm(rbac.PermAlertWrite), h.updateAlertRule)
			protected.PATCH("/alert-rules/:id/toggle", h.requirePerm(rbac.PermAlertWrite), h.toggleAlertRule)
			protected.DELETE("/alert-rules/:id", h.requirePerm(rbac.PermAlertWrite), h.deleteAlertRule)

			protected.GET("/alert-events", h.requirePerm(rbac.PermAlertRead), h.listAlertEvents)
			protected.POST("/alert-events/:id/resolve", h.requirePerm(rbac.PermAlertWrite), h.resolveAlertEvent)

			protected.GET("/rbac/permissions", h.requirePerm(rbac.PermRBACRead), h.listPermissions)
			protected.GET("/rbac/roles", h.requirePerm(rbac.PermRBACRead), h.listRoles)
			protected.POST("/rbac/roles", h.requirePerm(rbac.PermRBACWrite), h.createRole)
			protected.PUT("/rbac/roles/:id", h.requirePerm(rbac.PermRBACWrite), h.updateRole)
			protected.DELETE("/rbac/roles/:id", h.requirePerm(rbac.PermRBACWrite), h.deleteRole)
			protected.GET("/rbac/users", h.requirePerm(rbac.PermRBACRead), h.listUsers)
			protected.POST("/rbac/users", h.requirePerm(rbac.PermRBACWrite), h.createUser)
			protected.PUT("/rbac/users/:id", h.requirePerm(rbac.PermRBACWrite), h.updateUser)
			protected.DELETE("/rbac/users/:id", h.requirePerm(rbac.PermRBACWrite), h.deleteUser)

			protected.GET("/audit-logs", h.requirePerm(rbac.PermAuditRead), h.listAuditLogs)
			protected.GET("/audit-logs/:id", h.requirePerm(rbac.PermAuditRead), h.getAuditLog)

			protected.GET("/queues/decoders", h.requirePerm(rbac.PermQueueRead), h.listQueueDecoders)
			protected.POST("/queues/decode-preview", h.requirePerm(rbac.PermQueueRead), h.previewQueueDecode)
			protected.GET("/queues/connections", h.requirePerm(rbac.PermQueueRead), h.listQueueConnections)
			protected.POST("/queues/connections/test", h.requirePerm(rbac.PermQueueOperate), h.testQueueConnection)
			protected.POST("/queues/connections", h.requirePerm(rbac.PermQueueOperate), h.createQueueConnection)
			protected.PUT("/queues/connections/:id", h.requirePerm(rbac.PermQueueOperate), h.updateQueueConnection)
			protected.DELETE("/queues/connections/:id", h.requirePerm(rbac.PermQueueOperate), h.deleteQueueConnection)
			protected.POST("/queues/connections/:id/ping", h.requirePerm(rbac.PermQueueRead), h.pingQueueConnection)
			protected.GET("/queues/connections/:id/pipelines", h.requirePerm(rbac.PermQueueRead), h.listQueuePipelines)
			protected.POST("/queues/connections/:id/pipelines", h.requirePerm(rbac.PermQueueOperate), h.createQueuePipeline)
			protected.PUT("/queues/pipelines/:id", h.requirePerm(rbac.PermQueueOperate), h.updateQueuePipeline)
			protected.DELETE("/queues/pipelines/:id", h.requirePerm(rbac.PermQueueOperate), h.deleteQueuePipeline)
			protected.GET("/queues/connections/:id/stats", h.requirePerm(rbac.PermQueueRead), h.listQueueStats)
			protected.GET("/queues/connections/:id/messages", h.requirePerm(rbac.PermQueueRead), h.peekQueueMessages)
			protected.POST("/queues/connections/:id/dlq/replay", h.requirePerm(rbac.PermQueueOperate), h.replayQueueDLQ)
			protected.POST("/queues/connections/:id/dlq/delete", h.requirePerm(rbac.PermQueueOperate), h.deleteQueueDLQ)
			protected.POST("/queues/connections/:id/purge", h.requirePerm(rbac.PermQueueOperate), h.purgeQueue)

			protected.GET("/releases", h.requirePerm(rbac.PermNodeRead), h.listReleases)
			protected.POST("/releases", h.requirePerm(rbac.PermUpgradeWrite), h.uploadRelease)
			protected.DELETE("/releases/:id", h.requirePerm(rbac.PermUpgradeWrite), h.deleteRelease)
			protected.POST("/releases/:id/rollout", h.requirePerm(rbac.PermUpgradeWrite), h.rolloutRelease)

			protected.GET("/stream", h.streamEventsSSE)
			protected.GET("/stream/logs", h.requirePerm(rbac.PermProcessRead), h.streamLogsSSE)
		}
	}

	spa := ui.SPAHandler()
	r.NoRoute(func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, "/api/") {
			c.JSON(http.StatusNotFound, gin.H{"error": "api endpoint not found"})
			return
		}
		spa.ServeHTTP(c.Writer, c.Request)
	})

	return r
}

type handler struct {
	deps Dependencies
}

func (h *handler) authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		rawToken := strings.TrimSpace(c.GetHeader("Authorization"))
		if rawToken == "" {
			// EventSource in browsers cannot set Authorization header; accept ?token= on SSE routes.
			rawToken = strings.TrimSpace(c.Query("token"))
		}
		claims, err := h.deps.Auth.VerifyUserToken(rawToken)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		c.Set(ctxUserKey, claims)
		c.Next()
	}
}

func currentUser(c *gin.Context) *auth.UserClaims {
	v, _ := c.Get(ctxUserKey)
	claims, _ := v.(*auth.UserClaims)
	return claims
}

// --- Auth ---

type loginRequest struct {
	Username string `json:"username" binding:"required"`
	Password string `json:"password" binding:"required"`
}

func (h *handler) login(c *gin.Context) {
	var req loginRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "username and password are required"})
		return
	}

	user, err := h.deps.Store.GetUserByUsername(c.Request.Context(), strings.TrimSpace(req.Username))
	if err != nil || user.Status != "ACTIVE" || !auth.CheckPassword(req.Password, user.PasswordHash) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid username or password"})
		return
	}

	token, exp, err := h.deps.Auth.IssueUserToken(user.ID, user.Username, user.Role)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to sign token"})
		return
	}
	_ = h.deps.Store.TouchUserLogin(c.Request.Context(), user.ID)

	c.JSON(http.StatusOK, gin.H{
		"token":      token,
		"expires_at": exp.UnixMilli(),
		"user":       user,
	})
}

func (h *handler) me(c *gin.Context) {
	claims := currentUser(c)
	user, err := h.deps.Store.GetUserByID(c.Request.Context(), claims.UserID)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "user not found"})
		return
	}
	resp := gin.H{"user": user}
	if h.deps.RBAC != nil {
		if sub, sErr := h.deps.RBAC.ResolveSubject(c.Request.Context(), claims); sErr == nil {
			resp["permissions"] = sub.Permissions
			resp["node_selector"] = sub.NodeSelector
		}
	}
	c.JSON(http.StatusOK, resp)
}

// --- Dashboard ---

func (h *handler) dashboardSummary(c *gin.Context) {
	ctx := c.Request.Context()
	nodes, err := h.deps.Store.ListNodes(ctx, "", "")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	procs, err := h.deps.Store.ListNodeProcesses(ctx, "", "", "", "")
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	tasks, _ := h.deps.Store.ListAsyncTasks(ctx, 10)

	var onlineNodes, offlineNodes int
	var cpuSum, memSum, diskSum float64
	var metricCount int
	for _, n := range nodes {
		if n.Status == model.NodeStatusOnline {
			onlineNodes++
		} else {
			offlineNodes++
		}
		if n.Metrics != nil {
			cpuSum += n.Metrics.CPUUsagePct
			memSum += n.Metrics.MemUsagePct
			diskSum += n.Metrics.DiskUsagePct
			metricCount++
		}
	}

	var runningProcs, fatalProcs, stoppedProcs int
	for _, p := range procs {
		switch p.State {
		case "RUNNING":
			runningProcs++
		case "FATAL", "BACKOFF":
			fatalProcs++
		default:
			stoppedProcs++
		}
	}

	avgCPU, avgMem, avgDisk := 0.0, 0.0, 0.0
	if metricCount > 0 {
		avgCPU = cpuSum / float64(metricCount)
		avgMem = memSum / float64(metricCount)
		avgDisk = diskSum / float64(metricCount)
	}

	c.JSON(http.StatusOK, gin.H{
		"nodes": gin.H{
			"total":   len(nodes),
			"online":  onlineNodes,
			"offline": offlineNodes,
		},
		"processes": gin.H{
			"total":   len(procs),
			"running": runningProcs,
			"fatal":   fatalProcs,
			"stopped": stoppedProcs,
		},
		"cluster_metrics": gin.H{
			"avg_cpu_pct":  avgCPU,
			"avg_mem_pct":  avgMem,
			"avg_disk_pct": avgDisk,
		},
		"active_log_streams": h.deps.LogBroker.ActiveStreamCount(),
		"recent_tasks":       tasks,
		"center_version":     version.Version,
	})
}

// --- Nodes & Bootstrap Tokens ---

func (h *handler) listNodes(c *gin.Context) {
	nodes, err := h.deps.Store.ListNodes(c.Request.Context(), c.Query("status"), c.Query("q"))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": nodes, "total": len(nodes)})
}

func (h *handler) getNode(c *gin.Context) {
	node, err := h.deps.Store.GetNode(c.Request.Context(), c.Param("id"))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "node not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	procs, _ := h.deps.Store.ListNodeProcesses(c.Request.Context(), node.ID, "", "", "")
	c.JSON(http.StatusOK, gin.H{"node": node, "processes": procs})
}

type updateNodeRequest struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels"`
}

func (h *handler) updateNode(c *gin.Context) {
	nodeID := c.Param("id")
	if !h.authorizeNodes(c, rbac.PermNodeWrite, "NODE", "NODE_UPDATE", "node:"+nodeID, []string{nodeID}) {
		return
	}
	before, _ := h.deps.Store.GetNode(c.Request.Context(), nodeID)
	var req updateNodeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	node, err := h.deps.Store.UpdateNodeMeta(c.Request.Context(), nodeID, req.Name, req.Labels)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "node not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "NODE",
		Action:        "NODE_UPDATE",
		TargetSummary: fmt.Sprintf("node:%s (%s)", node.Name, node.ID),
		Before:        before,
		After:         node,
	})
	if req.Labels != nil && h.deps.Scheduler != nil {
		go func(nodeID string) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = h.deps.Scheduler.SyncNode(ctx, nodeID)
		}(node.ID)
	}
	c.JSON(http.StatusOK, gin.H{"node": node})
}

func (h *handler) deleteNode(c *gin.Context) {
	nodeID := c.Param("id")
	if !h.authorizeNodes(c, rbac.PermNodeWrite, "NODE", "NODE_DELETE", "node:"+nodeID, []string{nodeID}) {
		return
	}
	before, _ := h.deps.Store.GetNode(c.Request.Context(), nodeID)
	if err := h.deps.Store.DeleteNode(c.Request.Context(), nodeID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "node not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "NODE",
		Action:        "NODE_DELETE",
		TargetSummary: fmt.Sprintf("node:%s", nodeID),
		Before:        before,
	})
	c.JSON(http.StatusOK, gin.H{"deleted": true})
}

func (h *handler) listBootstrapTokens(c *gin.Context) {
	list, err := h.deps.Store.ListBootstrapTokens(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"items":     list,
		"grpc_addr": h.deps.Config.Server.GRPCAddr,
		"base_url":  h.deps.Config.Server.PublicBaseURL,
	})
}

type createTokenRequest struct {
	Name          string            `json:"name" binding:"required"`
	DefaultLabels map[string]string `json:"default_labels"`
	MaxUses       int               `json:"max_uses"`
	TTLHours      int               `json:"ttl_hours"`
}

func (h *handler) createBootstrapToken(c *gin.Context) {
	var req createTokenRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	rawToken, err := crypto.GenerateRandomToken("bt_", 16)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate token"})
		return
	}
	var exp *time.Time
	if req.TTLHours > 0 {
		t := time.Now().Add(time.Duration(req.TTLHours) * time.Hour)
		exp = &t
	}
	claims := currentUser(c)
	tok, err := h.deps.Store.CreateBootstrapToken(
		c.Request.Context(),
		strings.TrimSpace(req.Name),
		rawToken,
		req.DefaultLabels,
		req.MaxUses,
		exp,
		claims.Username,
	)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusCreated, gin.H{
		"token":       tok,
		"plain_token": rawToken,
	})
}

func (h *handler) revokeBootstrapToken(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid token id"})
		return
	}
	if err := h.deps.Store.RevokeBootstrapToken(c.Request.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "token not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"revoked": true})
}

// --- Processes & Async Tasks ---

func (h *handler) listProcesses(c *gin.Context) {
	procs, err := h.deps.Store.ListNodeProcesses(
		c.Request.Context(),
		c.Query("node_id"),
		c.Query("driver"),
		c.Query("state"),
		c.Query("q"),
	)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": procs, "total": len(procs)})
}

type processActionRequest struct {
	NodeIDs     []string `json:"node_ids" binding:"required,min=1"`
	Driver      string   `json:"driver"`
	ProgramName string   `json:"program_name"`
	Action      string   `json:"action" binding:"required"` // start | stop | restart | reload | list
	TimeoutSec  int32    `json:"timeout_sec"`
}

func (h *handler) dispatchProcessAction(c *gin.Context) {
	var req processActionRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	protoAction, actionLabel, err := mapProcessAction(req.Action)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.ProgramName = normalizeSystemdProgramName(req.Driver, req.ProgramName)
	if protoAction != scv1.CommandAction_COMMAND_ACTION_PROC_LIST && protoAction != scv1.CommandAction_COMMAND_ACTION_PROC_RELOAD && strings.TrimSpace(req.ProgramName) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "program_name is required for start/stop/restart"})
		return
	}
	if err := validateProcessActionSafety(req.Driver, req.Action, req.ProgramName); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if !h.authorizeNodes(c, rbac.PermProcessOperate, "PROCESS", actionLabel, fmt.Sprintf("%s %s (%d nodes)", actionLabel, req.ProgramName, len(req.NodeIDs)), req.NodeIDs) {
		return
	}

	targets := make([]session.DispatchTarget, 0, len(req.NodeIDs))
	for _, nid := range req.NodeIDs {
		targetName := req.ProgramName
		if targetName == "" {
			targetName = actionLabel
		}
		targets = append(targets, session.DispatchTarget{
			NodeID:     nid,
			TargetName: targetName,
			Request: &scv1.CommandRequest{
				Action:     protoAction,
				TimeoutSec: req.TimeoutSec,
				Target: &scv1.CommandRequest_ProcTarget{
					ProcTarget: &scv1.ProcessActionTarget{
						Driver:      req.Driver,
						ProgramName: req.ProgramName,
					},
				},
			},
		})
	}

	claims := currentUser(c)
	title := fmt.Sprintf("%s %s (%d nodes)", actionLabel, req.ProgramName, len(req.NodeIDs))
	task, err := h.deps.Sessions.DispatchAsyncTask(c.Request.Context(), actionLabel, strings.TrimSpace(title), claims.Username, targets)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"task": task})
}

type processConfigRequest struct {
	NodeIDs  []string `json:"node_ids" binding:"required,min=1"`
	Name     string   `json:"name"`
	Driver   string   `json:"driver"`
	FileName string   `json:"file_name" binding:"required"`
	Content  string   `json:"content" binding:"required"`
}

func (h *handler) dispatchProcessConfig(c *gin.Context) {
	var req processConfigRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	driver := strings.TrimSpace(req.Driver)
	if driver == "" {
		driver = "supervisor"
	}
	if err := validateProcessConfigSafety(driver, req.FileName); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	cfgName := strings.TrimSpace(req.Name)
	if cfgName == "" {
		cfgName = strings.TrimSpace(req.FileName)
	}
	if !h.authorizeNodes(c, rbac.PermProcessConfig, "PROCESS", "PROCESS_CONFIG_UPDATE", fmt.Sprintf("%s/%s (%d nodes)", driver, strings.TrimSpace(req.FileName), len(req.NodeIDs)), req.NodeIDs) {
		return
	}
	var beforeConfContent string
	var beforeConfObj any
	if prevCfg, pErr := h.deps.Store.GetProcessConfig(c.Request.Context(), driver, strings.TrimSpace(req.FileName)); pErr == nil && prevCfg != nil {
		beforeConfContent = prevCfg.Content
		beforeConfObj = prevCfg
	}
	claims := currentUser(c)

	procCfg := &model.ProcessConfig{
		Name:               cfgName,
		Driver:             driver,
		TargetSelectorJSON: model.MarshalJSONString(map[string]any{"node_ids": req.NodeIDs}, "{}"),
		FileName:           strings.TrimSpace(req.FileName),
		Content:            req.Content,
		UpdatedBy:          claims.Username,
	}
	if err := h.deps.Store.SaveProcessConfig(c.Request.Context(), procCfg); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "PROCESS",
		Action:        "PROCESS_CONFIG_UPDATE",
		TargetSummary: fmt.Sprintf("%s/%s v%d (%d nodes)", driver, procCfg.FileName, procCfg.Version, len(req.NodeIDs)),
		Before:        beforeConfObj,
		After:         procCfg,
		RawBeforeText: beforeConfContent,
		RawAfterText:  procCfg.Content,
		HasRawDiff:    true,
	})

	targets := make([]session.DispatchTarget, 0, len(req.NodeIDs))
	for _, nid := range req.NodeIDs {
		targets = append(targets, session.DispatchTarget{
			NodeID:     nid,
			TargetName: procCfg.FileName,
			Request: &scv1.CommandRequest{
				Action: scv1.CommandAction_COMMAND_ACTION_PROC_WRITE_CONF,
				Target: &scv1.CommandRequest_ProcTarget{
					ProcTarget: &scv1.ProcessActionTarget{
						Driver:        driver,
						ConfigName:    procCfg.FileName,
						ConfigContent: procCfg.Content,
					},
				},
			},
		})
	}

	title := fmt.Sprintf("PROC_WRITE_CONF %s v%d (%d nodes)", procCfg.FileName, procCfg.Version, len(req.NodeIDs))
	task, err := h.deps.Sessions.DispatchAsyncTask(c.Request.Context(), "PROC_WRITE_CONF", title, claims.Username, targets)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"config": procCfg, "task": task})
}

func (h *handler) listProcessConfigs(c *gin.Context) {
	list, err := h.deps.Store.ListProcessConfigs(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": list})
}

type redeployProcessConfigRequest struct {
	NodeIDs []string `json:"node_ids"`
}

func (h *handler) redeployProcessConfig(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid config id"})
		return
	}
	procCfg, err := h.deps.Store.GetProcessConfigByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "process config not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var req redeployProcessConfigRequest
	_ = c.ShouldBindJSON(&req)
	nodeIDs := req.NodeIDs
	if len(nodeIDs) == 0 {
		nodeIDs = parseConfigNodeIDs(procCfg.TargetSelectorJSON)
	}
	if len(nodeIDs) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "at least one target node_id is required"})
		return
	}

	if !h.authorizeNodes(c, rbac.PermProcessConfig, "PROCESS", "PROCESS_CONFIG_DEPLOY", fmt.Sprintf("%s/%s v%d (%d nodes)", procCfg.Driver, procCfg.FileName, procCfg.Version, len(nodeIDs)), nodeIDs) {
		return
	}
	claims := currentUser(c)

	targets := make([]session.DispatchTarget, 0, len(nodeIDs))
	for _, nid := range nodeIDs {
		targets = append(targets, session.DispatchTarget{
			NodeID:     nid,
			TargetName: procCfg.FileName,
			Request: &scv1.CommandRequest{
				Action: scv1.CommandAction_COMMAND_ACTION_PROC_WRITE_CONF,
				Target: &scv1.CommandRequest_ProcTarget{
					ProcTarget: &scv1.ProcessActionTarget{
						Driver:        procCfg.Driver,
						ConfigName:    procCfg.FileName,
						ConfigContent: procCfg.Content,
					},
				},
			},
		})
	}

	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "PROCESS",
		Action:        "PROCESS_CONFIG_DEPLOY",
		TargetSummary: fmt.Sprintf("%s/%s v%d -> %d nodes", procCfg.Driver, procCfg.FileName, procCfg.Version, len(nodeIDs)),
		After:         procCfg,
	})
	title := fmt.Sprintf("PROC_WRITE_CONF %s v%d (%d nodes)", procCfg.FileName, procCfg.Version, len(nodeIDs))
	task, err := h.deps.Sessions.DispatchAsyncTask(c.Request.Context(), "PROC_WRITE_CONF", title, claims.Username, targets)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"config": procCfg, "task": task})
}

type deleteProcessConfigRequest struct {
	ApplyRemote *bool    `json:"apply_remote"`
	NodeIDs     []string `json:"node_ids"`
}

func (h *handler) deleteProcessConfig(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid config id"})
		return
	}
	procCfg, err := h.deps.Store.GetProcessConfigByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "process config not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var req deleteProcessConfigRequest
	_ = c.ShouldBindJSON(&req)

	applyRemote := true
	if req.ApplyRemote != nil {
		applyRemote = *req.ApplyRemote
	} else if q := strings.TrimSpace(c.Query("apply_remote")); q != "" {
		applyRemote = strings.EqualFold(q, "true") || q == "1"
	}

	nodeIDs := req.NodeIDs
	if len(nodeIDs) == 0 {
		nodeIDs = parseConfigNodeIDs(procCfg.TargetSelectorJSON)
	}
	if applyRemote && len(nodeIDs) > 0 {
		if err := validateProcessConfigSafety(procCfg.Driver, procCfg.FileName); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if !h.authorizeNodes(c, rbac.PermProcessConfig, "PROCESS", "PROCESS_CONFIG_DELETE", fmt.Sprintf("%s/%s (%d nodes)", procCfg.Driver, procCfg.FileName, len(nodeIDs)), nodeIDs) {
			return
		}
	}

	if err := h.deps.Store.DeleteProcessConfig(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "PROCESS",
		Action:        "PROCESS_CONFIG_DELETE",
		TargetSummary: fmt.Sprintf("%s/%s (apply_remote=%v, nodes=%d)", procCfg.Driver, procCfg.FileName, applyRemote, len(nodeIDs)),
		Before:        procCfg,
		RawBeforeText: procCfg.Content,
		RawAfterText:  "",
		HasRawDiff:    true,
	})

	var task *model.AsyncTask
	if applyRemote && len(nodeIDs) > 0 {
		claims := currentUser(c)
		targets := make([]session.DispatchTarget, 0, len(nodeIDs))
		for _, nid := range nodeIDs {
			targets = append(targets, session.DispatchTarget{
				NodeID:     nid,
				TargetName: procCfg.FileName,
				Request: &scv1.CommandRequest{
					Action: scv1.CommandAction_COMMAND_ACTION_PROC_WRITE_CONF,
					Target: &scv1.CommandRequest_ProcTarget{
						ProcTarget: &scv1.ProcessActionTarget{
							Driver:      procCfg.Driver,
							ProgramName: "__DELETE_CONF__",
							ConfigName:  procCfg.FileName,
						},
					},
				},
			})
		}
		title := fmt.Sprintf("PROC_DELETE_CONF %s (%d nodes)", procCfg.FileName, len(nodeIDs))
		task, err = h.deps.Sessions.DispatchAsyncTask(c.Request.Context(), "PROC_DELETE_CONF", title, claims.Username, targets)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusAccepted, gin.H{"deleted": true, "task": task})
		return
	}

	c.JSON(http.StatusOK, gin.H{"deleted": true})
}

func parseConfigNodeIDs(selectorJSON string) []string {
	if strings.TrimSpace(selectorJSON) == "" {
		return nil
	}
	var obj struct {
		NodeIDs []string `json:"node_ids"`
	}
	if err := json.Unmarshal([]byte(selectorJSON), &obj); err != nil {
		return nil
	}
	var out []string
	for _, id := range obj.NodeIDs {
		if s := strings.TrimSpace(id); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func (h *handler) listTasks(c *gin.Context) {
	limit, _ := strconv.Atoi(c.Query("limit"))
	tasks, err := h.deps.Store.ListAsyncTasks(c.Request.Context(), limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": tasks})
}

func (h *handler) getTask(c *gin.Context) {
	task, err := h.deps.Store.GetAsyncTask(c.Request.Context(), c.Param("id"))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"task": task})
}

// --- SSE Multiplexed Event Stream & Live Log Stream ---

func (h *handler) streamEventsSSE(c *gin.Context) {
	setSSEHeaders(c)
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "streaming unsupported"})
		return
	}

	ch, unsub := h.deps.Hub.Subscribe()
	defer unsub()

	// Send immediate connected frame so EventSource transitions to OPEN right away.
	writeSSEFrame(c.Writer, "connected", "0", map[string]any{"ts": time.Now().UnixMilli()})
	flusher.Flush()

	keepalive := time.NewTicker(25 * time.Second)
	defer keepalive.Stop()

	ctx := c.Request.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-keepalive.C:
			_, _ = c.Writer.Write([]byte(": keepalive\n\n"))
			flusher.Flush()
		case ev, open := <-ch:
			if !open {
				return
			}
			writeSSEFrame(c.Writer, ev.Type, ev.ID, ev.Data)
			flusher.Flush()
		}
	}
}

func (h *handler) streamLogsSSE(c *gin.Context) {
	tailLines, _ := strconv.Atoi(c.DefaultQuery("tail_lines", "200"))
	driver := strings.TrimSpace(c.Query("driver"))
	target := logbroker.Target{
		NodeID:      strings.TrimSpace(c.Query("node_id")),
		Driver:      driver,
		ProgramName: normalizeSystemdProgramName(driver, c.Query("program")),
		StreamType:  strings.TrimSpace(c.DefaultQuery("stream_type", "stdout")),
		LogPath:     strings.TrimSpace(c.Query("log_path")),
		TailLines:   int32(tailLines),
	}

	batchCh, unsub, err := h.deps.LogBroker.Subscribe(c.Request.Context(), target)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	defer unsub()

	setSSEHeaders(c)
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "streaming unsupported"})
		return
	}

	writeSSEFrame(c.Writer, "log.connected", "0", map[string]any{
		"node_id": target.NodeID,
		"program": target.ProgramName,
		"stream":  target.StreamType,
	})
	flusher.Flush()

	keepalive := time.NewTicker(25 * time.Second)
	defer keepalive.Stop()

	ctx := c.Request.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-keepalive.C:
			_, _ = c.Writer.Write([]byte(": keepalive\n\n"))
			flusher.Flush()
		case batch, open := <-batchCh:
			if !open {
				writeSSEFrame(c.Writer, "log.eof", "", map[string]any{"eof": true})
				flusher.Flush()
				return
			}
			payload := map[string]any{
				"stream_id":     batch.GetStreamId(),
				"node_id":       batch.GetNodeId(),
				"seq":           batch.GetSeq(),
				"produced_ms":   batch.GetProducedMs(),
				"lines":         batch.GetLines(),
				"dropped_lines": batch.GetDroppedLines(),
				"rotated":       batch.GetRotated(),
				"eof":           batch.GetEof(),
			}
			writeSSEFrame(c.Writer, "log.batch", strconv.FormatUint(batch.GetSeq(), 10), payload)
			flusher.Flush()
			if batch.GetEof() {
				return
			}
		}
	}
}

func setSSEHeaders(c *gin.Context) {
	h := c.Writer.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache, no-transform")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
}

func writeSSEFrame(w http.ResponseWriter, eventType, id string, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	if id != "" {
		_, _ = fmt.Fprintf(w, "id: %s\n", id)
	}
	if eventType != "" {
		_, _ = fmt.Fprintf(w, "event: %s\n", eventType)
	}
	_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
}

func mapProcessAction(raw string) (scv1.CommandAction, string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "list":
		return scv1.CommandAction_COMMAND_ACTION_PROC_LIST, "PROC_LIST", nil
	case "start":
		return scv1.CommandAction_COMMAND_ACTION_PROC_START, "PROC_START", nil
	case "stop":
		return scv1.CommandAction_COMMAND_ACTION_PROC_STOP, "PROC_STOP", nil
	case "restart":
		return scv1.CommandAction_COMMAND_ACTION_PROC_RESTART, "PROC_RESTART", nil
	case "reload":
		return scv1.CommandAction_COMMAND_ACTION_PROC_RELOAD, "PROC_RELOAD", nil
	default:
		return scv1.CommandAction_COMMAND_ACTION_UNSPECIFIED, "", fmt.Errorf("unsupported process action %q", raw)
	}
}

func corsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.Writer.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Origin, Content-Type, Authorization, Accept")
		if c.Request.Method == http.MethodOptions {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}
		c.Next()
	}
}
