package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/audit"
	"server-center/center/internal/rbac"
	"server-center/center/internal/release"
	"server-center/center/internal/store"
)

func (h *handler) listReleases(c *gin.Context) {
	items, err := h.deps.Store.ListAgentReleases(c.Request.Context(), c.Query("os"), c.Query("arch"))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

func (h *handler) uploadRelease(c *gin.Context) {
	if h.deps.ReleaseManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "release manager not configured"})
		return
	}
	// Limit multipart request body cleanly slightly above 64 MiB binary cap.
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, release.MaxBinaryBytes+2*1024*1024)

	fh, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "binary 'file' form field is required: " + err.Error()})
		return
	}
	f, err := fh.Open()
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "open uploaded file failed: " + err.Error()})
		return
	}
	defer f.Close()

	graySelector := map[string]string{}
	if rawSel := strings.TrimSpace(c.PostForm("gray_selector")); rawSel != "" {
		if err := json.Unmarshal([]byte(rawSel), &graySelector); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid gray_selector JSON: " + err.Error()})
			return
		}
	}

	claims := currentUser(c)
	uploader := "system"
	if claims != nil && claims.Username != "" {
		uploader = claims.Username
	}

	rel, err := h.deps.ReleaseManager.Upload(c.Request.Context(), release.UploadInput{
		Version:      c.PostForm("version"),
		OS:           c.PostForm("os"),
		Arch:         c.PostForm("arch"),
		FileName:     fh.Filename,
		ReleaseNotes: c.PostForm("release_notes"),
		GraySelector: graySelector,
		UploadedBy:   uploader,
		Body:         f,
	})
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "UPGRADE",
		Action:        "AGENT_RELEASE_UPLOAD",
		TargetSummary: fmt.Sprintf("release:%s (%s/%s)", rel.Version, rel.OS, rel.Arch),
		After:         rel,
	})
	c.JSON(http.StatusCreated, gin.H{"release": rel})
}

func (h *handler) deleteRelease(c *gin.Context) {
	if h.deps.ReleaseManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "release manager not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid release id"})
		return
	}
	deleted, err := h.deps.ReleaseManager.Delete(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "release not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "UPGRADE",
		Action:        "AGENT_RELEASE_DELETE",
		TargetSummary: fmt.Sprintf("release:%s (%s/%s)", deleted.Version, deleted.OS, deleted.Arch),
		Before:        deleted,
	})
	c.JSON(http.StatusOK, gin.H{"deleted": true})
}

func (h *handler) downloadRelease(c *gin.Context) {
	if h.deps.ReleaseManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "release manager not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid release id"})
		return
	}

	// Authenticate either via HMAC-signed query token (for Agents) or valid user/agent Bearer JWT.
	authorized := h.deps.ReleaseManager.VerifyDownloadSignature(id, c.Query("exp"), c.Query("sig"))
	if !authorized {
		rawTok := strings.TrimSpace(c.GetHeader("Authorization"))
		if rawTok != "" && h.deps.Auth != nil {
			if _, err := h.deps.Auth.VerifyUserToken(rawTok); err == nil {
				authorized = true
			} else if _, err := h.deps.Auth.VerifyAgentToken(rawTok); err == nil {
				authorized = true
			}
		}
	}
	if !authorized {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid or expired release download signature"})
		return
	}

	rel, err := h.deps.Store.GetAgentRelease(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "release not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.Header("X-Content-SHA256", rel.SHA256Hex)
	c.Header("Content-Disposition", fmt.Sprintf("attachment; filename=%q", rel.FileName))
	c.File(rel.FilePath)
}

type rolloutReleasePayload struct {
	NodeIDs         []string          `json:"node_ids"`
	LabelSelector   map[string]string `json:"label_selector"`
	CanaryCount     int               `json:"canary_count"`
	DownloadBaseURL string            `json:"download_base_url"`
}

func (h *handler) rolloutRelease(c *gin.Context) {
	if h.deps.ReleaseManager == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "release manager not configured"})
		return
	}
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid release id"})
		return
	}
	var req rolloutReleasePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// Enforce node-scope RBAC when operator specifies explicit nodes.
	claims := currentUser(c)
	operator := "system"
	if claims != nil && claims.Username != "" {
		operator = claims.Username
	}
	if len(req.NodeIDs) > 0 && !h.authorizeNodes(c, rbac.PermUpgradeWrite, "UPGRADE", "AGENT_SELF_UPGRADE", fmt.Sprintf("release:%d", id), req.NodeIDs) {
		return
	}

	baseURL := strings.TrimSpace(req.DownloadBaseURL)
	if baseURL == "" && c.Request.Host != "" {
		scheme := "http"
		if c.Request.TLS != nil || strings.EqualFold(c.GetHeader("X-Forwarded-Proto"), "https") {
			scheme = "https"
		}
		baseURL = scheme + "://" + c.Request.Host
	}

	res, err := h.deps.ReleaseManager.DispatchRollout(c.Request.Context(), release.RolloutRequest{
		ReleaseID:     id,
		NodeIDs:       req.NodeIDs,
		LabelSelector: req.LabelSelector,
		CanaryCount:   req.CanaryCount,
		DownloadBase:  baseURL,
		OperatorID:    operator,
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "release not found"})
			return
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "UPGRADE",
		Action:        "AGENT_SELF_UPGRADE",
		TargetSummary: fmt.Sprintf("release:%s -> %d nodes (%v)", res.Release.Version, len(res.MatchedNodes), res.MatchedNodes),
		After: map[string]any{
			"release_id":    res.Release.ID,
			"version":       res.Release.Version,
			"matched_nodes": res.MatchedNodes,
			"skipped_nodes": res.SkippedNodes,
			"task_id":       res.Task.TaskID,
		},
	})
	c.JSON(http.StatusAccepted, res)
}
