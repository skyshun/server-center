package httpapi

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/audit"
	"server-center/center/internal/model"
	"server-center/center/internal/queue"
	"server-center/center/internal/store"
	"server-center/pkg/decoder"
	"server-center/pkg/queuedriver"
)

// --- Decoders Discovery & Interactive Playground ---

func (h *handler) listQueueDecoders(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"items": decoder.AvailableDecoders(),
	})
}

type decodePreviewRequest struct {
	Payload       string   `json:"payload"`
	PayloadBase64 string   `json:"payload_base64"`
	DecoderChain  []string `json:"decoder_chain"`
}

func (h *handler) previewQueueDecode(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	var req decodePreviewRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	var raw []byte
	if strings.TrimSpace(req.PayloadBase64) != "" {
		b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(req.PayloadBase64))
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid payload_base64: " + err.Error()})
			return
		}
		raw = b
	} else {
		raw = []byte(req.Payload)
	}

	view, err := h.deps.QueueManager.TestDecode(c.Request.Context(), raw, req.DecoderChain)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"decoded": view})
}

// --- Queue Connections CRUD ---

type queueConnectionPayload struct {
	ID              uint64                        `json:"id,omitempty"`
	Name            string                        `json:"name"`
	Driver          string                        `json:"driver"`
	DSN             string                        `json:"dsn"`
	DBIndex         int                           `json:"db_index"`
	TLSEnabled      bool                          `json:"tls_enabled"`
	KeyPrefix       string                        `json:"key_prefix"`
	DefaultDecoders []string                      `json:"default_decoders"`
	Status          string                        `json:"status"`
	Options         *model.QueueConnectionOptions `json:"options,omitempty"`
}

func resolveConnectionInput(req queueConnectionPayload, prevDSN string, prevOpts model.QueueConnectionOptions) (plainDSN string, mergedOpts model.QueueConnectionOptions, dbIndex int, tlsEnabled bool) {
	dbIndex = req.DBIndex
	tlsEnabled = req.TLSEnabled

	if req.Options != nil {
		mergedOpts = queue.MergeMaskedOptions(*req.Options, prevOpts)
	} else {
		mergedOpts = prevOpts
	}

	if strings.TrimSpace(mergedOpts.Host) != "" && (req.Options != nil && strings.TrimSpace(req.Options.Host) != "") {
		if mergedOpts.Port <= 0 {
			mergedOpts.Port = 6379
		}
		plainDSN = queue.BuildDSNFromParts(mergedOpts.Host, mergedOpts.Port, mergedOpts.Username, mergedOpts.Password, dbIndex, tlsEnabled)
		return plainDSN, mergedOpts, dbIndex, tlsEnabled
	}

	// Fallback to raw DSN mode (backward compatible with legacy DSN-only payloads).
	plainDSN = queue.MergeMaskedDSN(req.DSN, prevDSN)
	if h, p, u, pw, parsedDB, parsedTLS, ok := queue.ParseDSNParts(plainDSN, dbIndex); ok {
		mergedOpts.Host = h
		mergedOpts.Port = p
		mergedOpts.Username = u
		mergedOpts.Password = pw
		dbIndex = parsedDB
		if parsedTLS {
			tlsEnabled = true
		}
	}
	return plainDSN, mergedOpts, dbIndex, tlsEnabled
}

func (h *handler) testQueueConnection(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	var req queueConnectionPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	drvType := strings.ToLower(strings.TrimSpace(req.Driver))
	if drvType == "" {
		drvType = model.QueueDriverRedis
	}

	var (
		prevDSN  string
		prevOpts model.QueueConnectionOptions
	)
	if req.ID > 0 {
		if existing, err := h.deps.Store.GetQueueConnection(c.Request.Context(), req.ID); err == nil {
			prevDSN, _ = h.deps.QueueManager.DecryptDSN(existing.EncryptedDSN)
			prevOpts, _ = h.deps.QueueManager.DecryptOptions(existing.EncryptedOptionsJSON)
			if prevOpts.Host == "" && prevDSN != "" {
				if ph, pp, pu, ppw, _, _, ok := queue.ParseDSNParts(prevDSN, existing.DBIndex); ok {
					prevOpts.Host = ph
					prevOpts.Port = pp
					prevOpts.Username = pu
					prevOpts.Password = ppw
				}
			}
		}
	}

	plainDSN, mergedOpts, dbIndex, tlsEnabled := resolveConnectionInput(req, prevDSN, prevOpts)
	if err := h.deps.QueueManager.TestConnection(c.Request.Context(), drvType, plainDSN, dbIndex, tlsEnabled, strings.TrimSpace(req.KeyPrefix), mergedOpts); err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"ok": false, "error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (h *handler) listQueueConnections(c *gin.Context) {
	items, err := h.deps.Store.ListQueueConnections(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if h.deps.QueueManager != nil {
		for i := range items {
			h.deps.QueueManager.HydrateConnectionMasked(&items[i])
		}
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

func (h *handler) createQueueConnection(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	var req queueConnectionPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	req.Driver = strings.ToLower(strings.TrimSpace(req.Driver))
	if req.Driver == "" {
		req.Driver = model.QueueDriverRedis
	}
	if req.Name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
		return
	}
	if len(req.DefaultDecoders) == 0 {
		req.DefaultDecoders = []string{"json_pretty"}
	}

	plainDSN, mergedOpts, dbIndex, tlsEnabled := resolveConnectionInput(req, "", model.QueueConnectionOptions{})
	if err := h.deps.QueueManager.ValidateConnectionConfig(req.Driver, plainDSN, dbIndex, tlsEnabled, mergedOpts, req.DefaultDecoders); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	encDSN, err := h.deps.QueueManager.EncryptDSN(plainDSN)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encrypt dsn failed"})
		return
	}
	encOpts, err := h.deps.QueueManager.EncryptOptions(mergedOpts)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encrypt connection options failed"})
		return
	}

	status := strings.ToUpper(strings.TrimSpace(req.Status))
	if status == "" {
		status = model.QueueConnStatusActive
	}
	conn := &model.QueueConnection{
		Name:                 req.Name,
		Driver:               req.Driver,
		EncryptedDSN:         encDSN,
		EncryptedOptionsJSON: encOpts,
		DBIndex:              dbIndex,
		TLSEnabled:           tlsEnabled,
		KeyPrefix:            strings.TrimSpace(req.KeyPrefix),
		DefaultDecoders:      req.DefaultDecoders,
		Status:               status,
	}
	if err := h.deps.Store.CreateQueueConnection(c.Request.Context(), conn); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	h.deps.QueueManager.HydrateConnectionMasked(conn)
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_CONNECTION_CREATE",
		TargetSummary: fmt.Sprintf("queue-conn:%s (%s)", conn.Name, conn.Driver),
		After:         conn,
	})
	c.JSON(http.StatusCreated, gin.H{"connection": conn})
}

func (h *handler) updateQueueConnection(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	existing, err := h.deps.Store.GetQueueConnection(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	beforeView := *existing
	h.deps.QueueManager.HydrateConnectionMasked(&beforeView)

	var req queueConnectionPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = existing.Name
	}
	drvType := strings.ToLower(strings.TrimSpace(req.Driver))
	if drvType == "" {
		drvType = existing.Driver
	}

	prevPlain, _ := h.deps.QueueManager.DecryptDSN(existing.EncryptedDSN)
	prevOpts, _ := h.deps.QueueManager.DecryptOptions(existing.EncryptedOptionsJSON)
	if prevOpts.Host == "" && prevPlain != "" {
		if ph, pp, pu, ppw, _, _, ok := queue.ParseDSNParts(prevPlain, existing.DBIndex); ok {
			prevOpts.Host = ph
			prevOpts.Port = pp
			prevOpts.Username = pu
			prevOpts.Password = ppw
		}
	}

	defaultDecoders := req.DefaultDecoders
	if len(defaultDecoders) == 0 {
		defaultDecoders = existing.DefaultDecoders
	}

	mergedDSN, mergedOpts, dbIndex, tlsEnabled := resolveConnectionInput(req, prevPlain, prevOpts)
	if err := h.deps.QueueManager.ValidateConnectionConfig(drvType, mergedDSN, dbIndex, tlsEnabled, mergedOpts, defaultDecoders); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	encDSN, err := h.deps.QueueManager.EncryptDSN(mergedDSN)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encrypt dsn failed"})
		return
	}
	encOpts, err := h.deps.QueueManager.EncryptOptions(mergedOpts)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "encrypt connection options failed"})
		return
	}

	status := strings.ToUpper(strings.TrimSpace(req.Status))
	if status == "" {
		status = existing.Status
	}

	existing.Name = name
	existing.Driver = drvType
	existing.EncryptedDSN = encDSN
	existing.EncryptedOptionsJSON = encOpts
	existing.DBIndex = dbIndex
	existing.TLSEnabled = tlsEnabled
	existing.KeyPrefix = strings.TrimSpace(req.KeyPrefix)
	existing.DefaultDecoders = defaultDecoders
	existing.Status = status
	existing.LastError = ""

	if err := h.deps.Store.UpdateQueueConnection(c.Request.Context(), existing); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	h.deps.QueueManager.InvalidateConnection(id)
	h.deps.QueueManager.HydrateConnectionMasked(existing)

	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_CONNECTION_UPDATE",
		TargetSummary: fmt.Sprintf("queue-conn:%s (%d)", existing.Name, existing.ID),
		Before:        beforeView,
		After:         existing,
	})
	c.JSON(http.StatusOK, gin.H{"connection": existing})
}

func (h *handler) deleteQueueConnection(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	existing, err := h.deps.Store.GetQueueConnection(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if h.deps.QueueManager != nil {
		h.deps.QueueManager.HydrateConnectionMasked(existing)
	}
	if err := h.deps.Store.DeleteQueueConnection(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if h.deps.QueueManager != nil {
		h.deps.QueueManager.InvalidateConnection(id)
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_CONNECTION_DELETE",
		TargetSummary: fmt.Sprintf("queue-conn:%s (%d)", existing.Name, existing.ID),
		Before:        existing,
	})
	c.JSON(http.StatusOK, gin.H{"deleted": true})
}

func (h *handler) pingQueueConnection(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	if err := h.deps.QueueManager.PingConnection(c.Request.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"ok": false, "error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// --- Queue Pipelines CRUD ---

type queuePipelinePayload struct {
	QueuePattern    string   `json:"queue_pattern"`
	QueueLayout     string   `json:"queue_layout"`
	DLQName         string   `json:"dlq_name"`
	DelayedZSetName string   `json:"delayed_zset_name"`
	DecoderChain    []string `json:"decoder_chain"`
}

func (h *handler) listQueuePipelines(c *gin.Context) {
	connID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || connID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	items, err := h.deps.Store.ListQueuePipelines(c.Request.Context(), connID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

func (h *handler) createQueuePipeline(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	connID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || connID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	if _, err := h.deps.Store.GetQueueConnection(c.Request.Context(), connID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var req queuePipelinePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	layout := strings.ToLower(strings.TrimSpace(req.QueueLayout))
	if layout == "" {
		layout = queuedriver.LayoutPlainList
	}
	if err := h.deps.QueueManager.ValidatePipelineInput(req.QueuePattern, layout, req.DecoderChain); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	pipe := &model.QueuePipeline{
		ConnectionID:    connID,
		QueuePattern:    strings.TrimSpace(req.QueuePattern),
		QueueLayout:     layout,
		DLQName:         strings.TrimSpace(req.DLQName),
		DelayedZSetName: strings.TrimSpace(req.DelayedZSetName),
		DecoderChain:    req.DecoderChain,
	}
	if err := h.deps.Store.CreateQueuePipeline(c.Request.Context(), pipe); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_PIPELINE_CREATE",
		TargetSummary: fmt.Sprintf("queue-pipeline:%s (conn:%d)", pipe.QueuePattern, connID),
		After:         pipe,
	})
	c.JSON(http.StatusCreated, gin.H{"pipeline": pipe})
}

func (h *handler) updateQueuePipeline(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid pipeline id"})
		return
	}
	existing, err := h.deps.Store.GetQueuePipeline(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue pipeline not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	before := *existing

	var req queuePipelinePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	pattern := strings.TrimSpace(req.QueuePattern)
	if pattern == "" {
		pattern = existing.QueuePattern
	}
	layout := strings.ToLower(strings.TrimSpace(req.QueueLayout))
	if layout == "" {
		layout = existing.QueueLayout
	}
	if err := h.deps.QueueManager.ValidatePipelineInput(pattern, layout, req.DecoderChain); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	existing.QueuePattern = pattern
	existing.QueueLayout = layout
	existing.DLQName = strings.TrimSpace(req.DLQName)
	existing.DelayedZSetName = strings.TrimSpace(req.DelayedZSetName)
	existing.DecoderChain = req.DecoderChain

	if err := h.deps.Store.UpdateQueuePipeline(c.Request.Context(), existing); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_PIPELINE_UPDATE",
		TargetSummary: fmt.Sprintf("queue-pipeline:%s (%d)", existing.QueuePattern, existing.ID),
		Before:        before,
		After:         existing,
	})
	c.JSON(http.StatusOK, gin.H{"pipeline": existing})
}

func (h *handler) deleteQueuePipeline(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid pipeline id"})
		return
	}
	existing, err := h.deps.Store.GetQueuePipeline(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue pipeline not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if err := h.deps.Store.DeleteQueuePipeline(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_PIPELINE_DELETE",
		TargetSummary: fmt.Sprintf("queue-pipeline:%s (%d)", existing.QueuePattern, existing.ID),
		Before:        existing,
	})
	c.JSON(http.StatusOK, gin.H{"deleted": true})
}

// --- Queue Runtime Monitoring, Lossless Peek, DLQ Replay/Delete & Async Purge ---

func (h *handler) listQueueStats(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	connID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || connID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	pattern := strings.TrimSpace(c.Query("pattern"))
	items, err := h.deps.QueueManager.ListQueueStats(c.Request.Context(), connID, pattern)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

func (h *handler) peekQueueMessages(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	connID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || connID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	queueName := strings.TrimSpace(c.Query("queue"))
	if queueName == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "query parameter 'queue' is required"})
		return
	}
	kind := strings.TrimSpace(c.DefaultQuery("kind", "ready"))
	offset, _ := strconv.ParseInt(c.DefaultQuery("offset", "0"), 10, 64)
	limit, _ := strconv.ParseInt(c.DefaultQuery("limit", "20"), 10, 64)

	var overrideDecoders []string
	if rawDec := strings.TrimSpace(c.Query("decoders")); rawDec != "" {
		for _, part := range strings.Split(rawDec, ",") {
			if p := strings.TrimSpace(part); p != "" {
				overrideDecoders = append(overrideDecoders, p)
			}
		}
	}

	resp, err := h.deps.QueueManager.PeekMessages(c.Request.Context(), queue.PeekRequest{
		ConnectionID:     connID,
		QueueName:        queueName,
		Kind:             kind,
		Offset:           offset,
		Limit:            limit,
		OverrideDecoders: overrideDecoders,
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, resp)
}

type replayDLQRequest struct {
	DLQ         string   `json:"dlq"`
	TargetQueue string   `json:"target_queue"`
	MsgIDs      []string `json:"msg_ids"`
	BatchLimit  int      `json:"batch_limit"`
}

func (h *handler) replayQueueDLQ(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	connID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || connID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	var req replayDLQRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.DLQ = strings.TrimSpace(req.DLQ)
	req.TargetQueue = strings.TrimSpace(req.TargetQueue)
	if req.DLQ == "" || req.TargetQueue == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "dlq and target_queue are required"})
		return
	}

	res, err := h.deps.QueueManager.ReplayDeadLetters(c.Request.Context(), connID, req.DLQ, req.TargetQueue, req.MsgIDs, req.BatchLimit)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_DLQ_REPLAY",
		TargetSummary: fmt.Sprintf("dlq:%s -> %s (replayed=%d)", req.DLQ, req.TargetQueue, res.Replayed),
		After: map[string]any{
			"connection_id": connID,
			"dlq":           req.DLQ,
			"target_queue":  req.TargetQueue,
			"msg_ids_count": len(req.MsgIDs),
			"batch_limit":   req.BatchLimit,
			"result":        res,
		},
	})
	c.JSON(http.StatusOK, gin.H{"result": res})
}

type deleteDLQRequest struct {
	DLQ    string   `json:"dlq"`
	MsgIDs []string `json:"msg_ids"`
}

func (h *handler) deleteQueueDLQ(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	connID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || connID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	var req deleteDLQRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.DLQ = strings.TrimSpace(req.DLQ)
	if req.DLQ == "" || len(req.MsgIDs) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "dlq and non-empty msg_ids are required"})
		return
	}

	deleted, err := h.deps.QueueManager.DeleteDeadLetters(c.Request.Context(), connID, req.DLQ, req.MsgIDs)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_DLQ_DELETE",
		TargetSummary: fmt.Sprintf("dlq:%s (deleted=%d)", req.DLQ, deleted),
		After: map[string]any{
			"connection_id": connID,
			"dlq":           req.DLQ,
			"msg_ids":       req.MsgIDs,
			"deleted":       deleted,
		},
	})
	c.JSON(http.StatusOK, gin.H{"deleted": deleted})
}

type purgeQueueRequest struct {
	QueueName        string `json:"queue_name"`
	ConfirmQueueName string `json:"confirm_queue_name"`
}

func (h *handler) purgeQueue(c *gin.Context) {
	if h.deps.QueueManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue manager not configured"})
		return
	}
	connID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || connID == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid connection id"})
		return
	}
	var req purgeQueueRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.QueueName = strings.TrimSpace(req.QueueName)
	req.ConfirmQueueName = strings.TrimSpace(req.ConfirmQueueName)
	if req.QueueName == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "queue_name is required"})
		return
	}
	// Mandatory double confirmation for destructive purge operations.
	if req.ConfirmQueueName != req.QueueName {
		c.JSON(http.StatusBadRequest, gin.H{"error": "confirm_queue_name must exactly match queue_name"})
		return
	}

	claims := currentUser(c)
	operator := "system"
	if claims != nil && claims.Username != "" {
		operator = claims.Username
	}
	task, err := h.deps.QueueManager.PurgeQueueAsync(c.Request.Context(), connID, req.QueueName, operator)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "queue connection not found"})
			return
		}
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "QUEUE",
		Action:        "QUEUE_PURGE",
		TargetSummary: fmt.Sprintf("queue:%s (conn:%d, task:%s)", req.QueueName, connID, task.TaskID),
		After: map[string]any{
			"connection_id": connID,
			"queue_name":    req.QueueName,
			"task_id":       task.TaskID,
		},
	})
	c.JSON(http.StatusAccepted, gin.H{"task": task})
}
