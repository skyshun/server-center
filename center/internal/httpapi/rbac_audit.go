package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/audit"
	"server-center/center/internal/auth"
	"server-center/center/internal/model"
	"server-center/center/internal/rbac"
	"server-center/center/internal/store"
)

// --- RBAC Middleware & Scope Enforcement Helpers ---

func (h *handler) requirePerm(perm string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if h.deps.RBAC == nil {
			c.Next()
			return
		}
		claims := currentUser(c)
		if _, err := h.deps.RBAC.Authorize(c.Request.Context(), claims, perm); err != nil {
			module := moduleFromPerm(perm)
			action := strings.ToUpper(strings.ReplaceAll(perm, ":", "_"))
			audit.RecordDenied(c, h.deps.Audit, claims, module, action, fmt.Sprintf("%s %s", c.Request.Method, c.Request.URL.Path), err.Error())
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": err.Error()})
			return
		}
		c.Next()
	}
}

func (h *handler) authorizeNodes(c *gin.Context, perm, module, action, targetSummary string, nodeIDs []string) bool {
	if h.deps.RBAC == nil {
		return true
	}
	claims := currentUser(c)
	if _, err := h.deps.RBAC.AuthorizeNodes(c.Request.Context(), claims, perm, nodeIDs); err != nil {
		audit.RecordDenied(c, h.deps.Audit, claims, module, action, targetSummary, err.Error())
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": err.Error()})
		return false
	}
	return true
}

func (h *handler) authorizeCronSelector(c *gin.Context, perm, action, targetSummary string, sel model.CronNodeSelector) bool {
	if h.deps.RBAC == nil {
		return true
	}
	claims := currentUser(c)
	if _, err := h.deps.RBAC.AuthorizeCronSelector(c.Request.Context(), claims, perm, sel); err != nil {
		audit.RecordDenied(c, h.deps.Audit, claims, "CRON", action, targetSummary, err.Error())
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": err.Error()})
		return false
	}
	return true
}

func moduleFromPerm(perm string) string {
	parts := strings.SplitN(strings.TrimSpace(perm), ":", 2)
	if len(parts) == 0 || parts[0] == "" {
		return "SYSTEM"
	}
	switch strings.ToLower(parts[0]) {
	case "node", "token":
		return "NODE"
	case "process":
		return "PROCESS"
	case "cron":
		return "CRON"
	case "alert":
		return "ALERT"
	case "queue":
		return "QUEUE"
	case "rbac":
		return "RBAC"
	case "audit":
		return "AUDIT"
	case "upgrade":
		return "UPGRADE"
	default:
		return strings.ToUpper(parts[0])
	}
}

// --- RBAC Management APIs ---

func (h *handler) listPermissions(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"items": rbac.Catalog()})
}

func (h *handler) listRoles(c *gin.Context) {
	items, err := h.deps.Store.ListRoles(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

type rolePayload struct {
	Name         string            `json:"name"`
	DisplayName  string            `json:"display_name"`
	Description  string            `json:"description"`
	Permissions  []string          `json:"permissions"`
	NodeSelector map[string]string `json:"node_selector"`
}

func (h *handler) createRole(c *gin.Context) {
	var req rolePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.Name = strings.ToLower(strings.TrimSpace(req.Name))
	if req.Name == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "role name is required"})
		return
	}
	if strings.TrimSpace(req.DisplayName) == "" {
		req.DisplayName = req.Name
	}
	role := &model.Role{
		Name:         req.Name,
		DisplayName:  strings.TrimSpace(req.DisplayName),
		Description:  strings.TrimSpace(req.Description),
		Permissions:  req.Permissions,
		NodeSelector: req.NodeSelector,
		IsBuiltin:    false,
	}
	if err := h.deps.Store.CreateRole(c.Request.Context(), role); err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "RBAC",
		Action:        "RBAC_ROLE_CREATE",
		TargetSummary: fmt.Sprintf("role:%s", role.Name),
		After:         role,
	})
	c.JSON(http.StatusCreated, gin.H{"role": role})
}

func (h *handler) updateRole(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid role id"})
		return
	}
	before, err := h.deps.Store.GetRoleByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "role not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var req rolePayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	updated := *before
	if strings.TrimSpace(req.DisplayName) != "" {
		updated.DisplayName = strings.TrimSpace(req.DisplayName)
	}
	updated.Description = strings.TrimSpace(req.Description)
	if req.Permissions != nil {
		updated.Permissions = req.Permissions
	}
	if req.NodeSelector != nil {
		updated.NodeSelector = req.NodeSelector
	}
	// Protect super_admin from accidentally losing global wildcard permission.
	if before.Name == rbac.RoleSuperAdmin {
		updated.Permissions = []string{rbac.PermAll}
		updated.NodeSelector = map[string]string{}
	}

	if err := h.deps.Store.UpdateRole(c.Request.Context(), &updated); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "RBAC",
		Action:        "RBAC_ROLE_UPDATE",
		TargetSummary: fmt.Sprintf("role:%s (#%d)", updated.Name, updated.ID),
		Before:        before,
		After:         &updated,
	})
	c.JSON(http.StatusOK, gin.H{"role": updated})
}

func (h *handler) deleteRole(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid role id"})
		return
	}
	before, err := h.deps.Store.GetRoleByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "role not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if err := h.deps.Store.DeleteRole(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "RBAC",
		Action:        "RBAC_ROLE_DELETE",
		TargetSummary: fmt.Sprintf("role:%s (#%d)", before.Name, before.ID),
		Before:        before,
	})
	c.JSON(http.StatusOK, gin.H{"deleted": true, "id": id})
}

func (h *handler) listUsers(c *gin.Context) {
	items, err := h.deps.Store.ListUsers(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": len(items)})
}

type userPayload struct {
	Username     string            `json:"username"`
	DisplayName  string            `json:"display_name"`
	Email        string            `json:"email"`
	Password     string            `json:"password"`
	Role         string            `json:"role"`
	Status       string            `json:"status"`
	NodeSelector map[string]string `json:"node_selector"`
}

func (h *handler) createUser(c *gin.Context) {
	var req userPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	req.Username = strings.TrimSpace(req.Username)
	if req.Username == "" || strings.TrimSpace(req.Password) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "username and password are required"})
		return
	}
	roleName := strings.TrimSpace(req.Role)
	if roleName == "" {
		roleName = rbac.RoleViewer
	}
	if _, err := h.deps.Store.GetRoleByName(c.Request.Context(), roleName); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("role %q does not exist", roleName)})
		return
	}

	hash, err := auth.HashPassword(req.Password)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "hash password failed"})
		return
	}
	display := strings.TrimSpace(req.DisplayName)
	if display == "" {
		display = req.Username
	}
	status := strings.ToUpper(strings.TrimSpace(req.Status))
	if status == "" {
		status = "ACTIVE"
	}

	user := &model.User{
		Username:     req.Username,
		DisplayName:  display,
		Email:        strings.TrimSpace(req.Email),
		PasswordHash: hash,
		Role:         roleName,
		AuthProvider: "local",
		Status:       status,
		NodeSelector: req.NodeSelector,
	}
	if err := h.deps.Store.CreateUser(c.Request.Context(), user); err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "RBAC",
		Action:        "RBAC_USER_CREATE",
		TargetSummary: fmt.Sprintf("user:%s (role=%s)", user.Username, user.Role),
		After:         user,
	})
	c.JSON(http.StatusCreated, gin.H{"user": user})
}

func (h *handler) updateUser(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	before, err := h.deps.Store.GetUserByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "user not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var req userPayload
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	updated := *before
	if strings.TrimSpace(req.DisplayName) != "" {
		updated.DisplayName = strings.TrimSpace(req.DisplayName)
	}
	if req.Email != "" {
		updated.Email = strings.TrimSpace(req.Email)
	}
	if strings.TrimSpace(req.Role) != "" {
		roleName := strings.TrimSpace(req.Role)
		if _, err := h.deps.Store.GetRoleByName(c.Request.Context(), roleName); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("role %q does not exist", roleName)})
			return
		}
		updated.Role = roleName
	}
	if strings.TrimSpace(req.Status) != "" {
		updated.Status = strings.ToUpper(strings.TrimSpace(req.Status))
	}
	if req.NodeSelector != nil {
		updated.NodeSelector = req.NodeSelector
	}
	updated.PasswordHash = ""
	if strings.TrimSpace(req.Password) != "" {
		hash, err := auth.HashPassword(req.Password)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "hash password failed"})
			return
		}
		updated.PasswordHash = hash
	}

	if err := h.deps.Store.UpdateUser(c.Request.Context(), &updated); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "RBAC",
		Action:        "RBAC_USER_UPDATE",
		TargetSummary: fmt.Sprintf("user:%s (#%d)", updated.Username, updated.ID),
		Before:        before,
		After:         &updated,
	})
	c.JSON(http.StatusOK, gin.H{"user": updated})
}

func (h *handler) deleteUser(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	if claims := currentUser(c); claims != nil && claims.UserID == id {
		c.JSON(http.StatusBadRequest, gin.H{"error": "cannot delete currently signed-in user"})
		return
	}
	before, err := h.deps.Store.GetUserByID(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "user not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if err := h.deps.Store.DeleteUser(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	audit.SetSnapshot(c, audit.Snapshot{
		Module:        "RBAC",
		Action:        "RBAC_USER_DELETE",
		TargetSummary: fmt.Sprintf("user:%s (#%d)", before.Username, before.ID),
		Before:        before,
	})
	c.JSON(http.StatusOK, gin.H{"deleted": true, "id": id})
}

// --- Read-Only Audit Logs APIs (Append-Only Security Boundary) ---

func (h *handler) listAuditLogs(c *gin.Context) {
	filter := store.AuditLogFilter{
		Module:       c.Query("module"),
		Action:       c.Query("action"),
		OperatorName: c.Query("operator"),
		ResultStatus: c.Query("result_status"),
		Keyword:      c.Query("q"),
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
	items, total, err := h.deps.Store.ListAuditLogs(c.Request.Context(), filter)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "total": total})
}

func (h *handler) getAuditLog(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid audit log id"})
		return
	}
	item, err := h.deps.Store.GetAuditLog(c.Request.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "audit log not found"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"audit_log": item})
}
