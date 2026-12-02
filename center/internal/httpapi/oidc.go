package httpapi

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/audit"
)

// oidcConfigPublic returns non-secret OIDC availability metadata for the Web Console LoginView.
func (h *handler) oidcConfigPublic(c *gin.Context) {
	if h.deps.OIDC == nil || !h.deps.OIDC.Enabled() {
		c.JSON(http.StatusOK, gin.H{
			"enabled": false,
		})
		return
	}
	cfg := h.deps.OIDC.Config()
	c.JSON(http.StatusOK, gin.H{
		"enabled":      true,
		"display_name": cfg.DisplayName,
		"login_url":    "/api/v1/auth/oidc/login",
	})
}

// oidcLogin initiates standard OIDC Authorization Code + PKCE flow.
func (h *handler) oidcLogin(c *gin.Context) {
	if h.deps.OIDC == nil || !h.deps.OIDC.Enabled() {
		c.JSON(http.StatusNotFound, gin.H{"error": "OIDC SSO is not enabled"})
		return
	}
	returnTo := strings.TrimSpace(c.DefaultQuery("return_to", "/"))
	authURL, state, err := h.deps.OIDC.BeginAuth(c.Request.Context(), returnTo)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}
	if strings.EqualFold(c.Query("format"), "json") {
		c.JSON(http.StatusOK, gin.H{
			"authorize_url": authURL,
			"state":         state,
		})
		return
	}
	c.Redirect(http.StatusFound, authURL)
}

// oidcCallback handles the IdP authorization code callback, verifies PKCE & ID token,
// maps RBAC roles, provisions/updates the user, and issues a Center session JWT.
func (h *handler) oidcCallback(c *gin.Context) {
	if h.deps.OIDC == nil || !h.deps.OIDC.Enabled() {
		c.JSON(http.StatusNotFound, gin.H{"error": "OIDC SSO is not enabled"})
		return
	}
	if idpErr := strings.TrimSpace(c.Query("error")); idpErr != "" {
		desc := strings.TrimSpace(c.Query("error_description"))
		c.JSON(http.StatusUnauthorized, gin.H{"error": fmt.Sprintf("oidc provider error: %s %s", idpErr, desc)})
		return
	}
	code := strings.TrimSpace(c.Query("code"))
	state := strings.TrimSpace(c.Query("state"))
	if code == "" || state == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing code or state parameter"})
		return
	}

	ident, returnTo, err := h.deps.OIDC.ExchangeCallback(c.Request.Context(), code, state)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}

	user, err := h.deps.Store.UpsertOIDCUser(c.Request.Context(), ident, h.deps.OIDC.Config().AutoCreateUsers)
	if err != nil {
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error()})
		return
	}

	token, exp, err := h.deps.Auth.IssueUserToken(user.ID, user.Username, user.Role)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to issue session token"})
		return
	}

	if h.deps.Audit != nil {
		_, _ = h.deps.Audit.Record(c.Request.Context(), audit.EntryInput{
			OperatorID:    user.ID,
			OperatorName:  user.Username,
			SourceIP:      c.ClientIP(),
			UserAgent:     c.Request.UserAgent(),
			Module:        "AUTH",
			Action:        "OIDC_LOGIN",
			TargetSummary: fmt.Sprintf("user:%s role:%s (oidc_sub:%s)", user.Username, user.Role, ident.Subject),
			After: map[string]any{
				"username":      user.Username,
				"role":          user.Role,
				"auth_provider": "oidc",
				"groups":        ident.Groups,
			},
			ResultStatus: "SUCCEEDED",
		})
	}

	if strings.EqualFold(c.Query("format"), "json") || strings.Contains(strings.ToLower(c.GetHeader("Accept")), "application/json") {
		c.JSON(http.StatusOK, gin.H{
			"token":      token,
			"expires_at": exp,
			"return_to":  returnTo,
			"user":       user,
		})
		return
	}

	// Browser redirect back into Web Console login callback handler.
	q := url.Values{}
	q.Set("oidc_token", token)
	q.Set("return_to", returnTo)
	c.Redirect(http.StatusFound, "/login?"+q.Encode())
}
