package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	// ErrOIDCDisabled indicates OIDC SSO is not enabled on this Center instance.
	ErrOIDCDisabled = errors.New("oidc: provider is disabled")
	// ErrInvalidOIDCState indicates the OAuth2 state token is unknown, expired, or already consumed.
	ErrInvalidOIDCState = errors.New("oidc: invalid or expired state parameter")
	// ErrInvalidIDToken indicates ID token signature or claim validation failed.
	ErrInvalidIDToken = errors.New("oidc: id_token validation failed")
)

// OIDCConfig configures standard OpenID Connect Discovery + OAuth2 Authorization Code + PKCE SSO.
type OIDCConfig struct {
	Enabled         bool              `yaml:"enabled" json:"enabled"`
	DisplayName     string            `yaml:"display_name" json:"display_name"`
	IssuerURL       string            `yaml:"issuer_url" json:"issuer_url"`
	ClientID        string            `yaml:"client_id" json:"client_id"`
	ClientSecret    string            `yaml:"client_secret" json:"-"`
	RedirectURL     string            `yaml:"redirect_url" json:"redirect_url"`
	Scopes          []string          `yaml:"scopes" json:"scopes"`
	RoleClaim       string            `yaml:"role_claim" json:"role_claim"`
	RoleMapping     map[string]string `yaml:"role_mapping" json:"role_mapping"`
	DefaultRole     string            `yaml:"default_role" json:"default_role"`
	AutoCreateUsers bool              `yaml:"auto_create_users" json:"auto_create_users"`
}

// OIDCIdentity represents a verified user identity returned by ExchangeCallback.
type OIDCIdentity struct {
	Subject     string   `json:"subject"`
	Username    string   `json:"username"`
	DisplayName string   `json:"display_name"`
	Email       string   `json:"email"`
	Groups      []string `json:"groups,omitempty"`
	MappedRole  string   `json:"mapped_role"`
}

type discoveryDoc struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserInfoEndpoint      string `json:"userinfo_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type jwksDoc struct {
	Keys []jwkKey `json:"keys"`
}

type pendingOIDCState struct {
	Verifier  string
	Nonce     string
	ReturnTo  string
	ExpiresAt time.Time
}

// OIDCProvider manages OIDC Discovery, JWKS caching, PKCE state lifecycles, and ID Token verification.
type OIDCProvider struct {
	cfg        OIDCConfig
	httpClient *http.Client
	nowFn      func() time.Time

	mu           sync.Mutex
	discovery    *discoveryDoc
	discoveryExp time.Time
	jwks         map[string]any // kid -> *rsa.PublicKey / *ecdsa.PublicKey ("" fallback when single key)
	jwksExp      time.Time
	states       map[string]pendingOIDCState
}

// NewOIDCProvider constructs an OIDCProvider with safe defaults.
func NewOIDCProvider(cfg OIDCConfig, httpClient *http.Client) *OIDCProvider {
	if strings.TrimSpace(cfg.DisplayName) == "" {
		cfg.DisplayName = "企业 SSO (OIDC)"
	}
	if len(cfg.Scopes) == 0 {
		cfg.Scopes = []string{"openid", "profile", "email", "groups"}
	}
	if strings.TrimSpace(cfg.RoleClaim) == "" {
		cfg.RoleClaim = "groups"
	}
	if strings.TrimSpace(cfg.DefaultRole) == "" {
		cfg.DefaultRole = "viewer"
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	return &OIDCProvider{
		cfg:        cfg,
		httpClient: httpClient,
		nowFn:      time.Now,
		states:     make(map[string]pendingOIDCState),
	}
}

// Enabled returns true when OIDC is enabled and minimally configured.
func (p *OIDCProvider) Enabled() bool {
	if p == nil || !p.cfg.Enabled {
		return false
	}
	return strings.TrimSpace(p.cfg.IssuerURL) != "" &&
		strings.TrimSpace(p.cfg.ClientID) != "" &&
		strings.TrimSpace(p.cfg.RedirectURL) != ""
}

// Config returns a copy of non-secret OIDC configuration metadata.
func (p *OIDCProvider) Config() OIDCConfig {
	if p == nil {
		return OIDCConfig{}
	}
	cp := p.cfg
	cp.ClientSecret = ""
	return cp
}

// BeginAuth initiates OIDC Authorization Code + PKCE (S256), returning the IdP redirect URL and state.
func (p *OIDCProvider) BeginAuth(ctx context.Context, returnTo string) (string, string, error) {
	if !p.Enabled() {
		return "", "", ErrOIDCDisabled
	}
	doc, err := p.discover(ctx)
	if err != nil {
		return "", "", err
	}

	state, err := randomURLSafeToken(32)
	if err != nil {
		return "", "", err
	}
	nonce, err := randomURLSafeToken(24)
	if err != nil {
		return "", "", err
	}
	verifier, err := randomURLSafeToken(48)
	if err != nil {
		return "", "", err
	}
	challenge := computePKCES256(verifier)

	now := p.nowFn()
	p.mu.Lock()
	p.pruneExpiredStatesLocked(now)
	p.states[state] = pendingOIDCState{
		Verifier:  verifier,
		Nonce:     nonce,
		ReturnTo:  sanitizeReturnTo(returnTo),
		ExpiresAt: now.Add(10 * time.Minute),
	}
	p.mu.Unlock()

	authURL, err := url.Parse(doc.AuthorizationEndpoint)
	if err != nil {
		return "", "", fmt.Errorf("oidc: invalid authorization_endpoint: %w", err)
	}
	q := authURL.Query()
	q.Set("response_type", "code")
	q.Set("client_id", p.cfg.ClientID)
	q.Set("redirect_uri", p.cfg.RedirectURL)
	q.Set("scope", strings.Join(p.cfg.Scopes, " "))
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("code_challenge", challenge)
	q.Set("code_challenge_method", "S256")
	authURL.RawQuery = q.Encode()

	return authURL.String(), state, nil
}

// ExchangeCallback completes the OAuth2 PKCE code exchange, verifies the ID Token (JWKS + issuer + aud + nonce),
// resolves mapped RBAC roles, and returns the verified OIDCIdentity and returnTo path.
func (p *OIDCProvider) ExchangeCallback(ctx context.Context, code, state string) (*OIDCIdentity, string, error) {
	if !p.Enabled() {
		return nil, "", ErrOIDCDisabled
	}
	code = strings.TrimSpace(code)
	state = strings.TrimSpace(state)
	if code == "" || state == "" {
		return nil, "", ErrInvalidOIDCState
	}

	// Atomically consume one-time state to prevent replay attacks.
	now := p.nowFn()
	p.mu.Lock()
	p.pruneExpiredStatesLocked(now)
	pending, ok := p.states[state]
	if ok {
		delete(p.states, state)
	}
	p.mu.Unlock()
	if !ok || now.After(pending.ExpiresAt) {
		return nil, "", ErrInvalidOIDCState
	}

	doc, err := p.discover(ctx)
	if err != nil {
		return nil, "", err
	}

	tokenResp, err := p.exchangeToken(ctx, doc.TokenEndpoint, code, pending.Verifier)
	if err != nil {
		return nil, "", err
	}

	claims := jwt.MapClaims{}
	if tokenResp.IDToken != "" {
		verified, err := p.verifyIDToken(ctx, doc, tokenResp.IDToken, pending.Nonce)
		if err != nil {
			return nil, "", err
		}
		claims = verified
	} else if tokenResp.AccessToken == "" {
		return nil, "", fmt.Errorf("%w: token response missing both id_token and access_token", ErrInvalidIDToken)
	}

	// Enrich with UserInfo endpoint if available and any identity/role fields are missing.
	if doc.UserInfoEndpoint != "" && tokenResp.AccessToken != "" {
		if uiClaims, err := p.fetchUserInfo(ctx, doc.UserInfoEndpoint, tokenResp.AccessToken); err == nil {
			for k, v := range uiClaims {
				if _, exists := claims[k]; !exists {
					claims[k] = v
				}
			}
		}
	}

	sub := strings.TrimSpace(claimString(claims["sub"]))
	if sub == "" {
		return nil, "", fmt.Errorf("%w: missing sub claim", ErrInvalidIDToken)
	}

	email := strings.TrimSpace(claimString(claims["email"]))
	username := strings.TrimSpace(claimString(claims["preferred_username"]))
	if username == "" && email != "" {
		username = strings.SplitN(email, "@", 2)[0]
	}
	if username == "" {
		username = "oidc_" + sanitizeUsername(sub)
	} else {
		username = sanitizeUsername(username)
	}

	displayName := strings.TrimSpace(claimString(claims["name"]))
	if displayName == "" {
		displayName = username
	}

	groups := extractClaimStrings(claims, p.cfg.RoleClaim)
	mappedRole := p.ResolveRole(groups)

	return &OIDCIdentity{
		Subject:     sub,
		Username:    username,
		DisplayName: displayName,
		Email:       email,
		Groups:      groups,
		MappedRole:  mappedRole,
	}, pending.ReturnTo, nil
}

// ResolveRole maps IdP groups/roles to a local RBAC role using RoleMapping and deterministic precedence.
func (p *OIDCProvider) ResolveRole(groups []string) string {
	if len(groups) == 0 || len(p.cfg.RoleMapping) == 0 {
		return p.cfg.DefaultRole
	}
	matched := make([]string, 0)
	for _, g := range groups {
		gTrim := strings.TrimSpace(g)
		if role, ok := p.cfg.RoleMapping[gTrim]; ok && strings.TrimSpace(role) != "" {
			matched = append(matched, strings.TrimSpace(role))
			continue
		}
		// Case-insensitive fallback match.
		for k, v := range p.cfg.RoleMapping {
			if strings.EqualFold(strings.TrimSpace(k), gTrim) && strings.TrimSpace(v) != "" {
				matched = append(matched, strings.TrimSpace(v))
				break
			}
		}
	}
	if len(matched) == 0 {
		return p.cfg.DefaultRole
	}
	// Highest privilege wins deterministically: super_admin > ops_engineer > custom > viewer.
	sort.Slice(matched, func(i, j int) bool {
		pi, pj := roleRank(matched[i]), roleRank(matched[j])
		if pi != pj {
			return pi > pj
		}
		return matched[i] < matched[j]
	})
	return matched[0]
}

func roleRank(role string) int {
	switch role {
	case "super_admin":
		return 100
	case "ops_engineer":
		return 70
	case "viewer":
		return 10
	default:
		return 50
	}
}

func (p *OIDCProvider) discover(ctx context.Context) (*discoveryDoc, error) {
	now := p.nowFn()
	p.mu.Lock()
	if p.discovery != nil && now.Before(p.discoveryExp) {
		doc := *p.discovery
		p.mu.Unlock()
		return &doc, nil
	}
	p.mu.Unlock()

	wellKnown := strings.TrimRight(strings.TrimSpace(p.cfg.IssuerURL), "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wellKnown, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("oidc: discovery request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("oidc: discovery returned HTTP %d", resp.StatusCode)
	}

	var doc discoveryDoc
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc); err != nil {
		return nil, fmt.Errorf("oidc: decode discovery document: %w", err)
	}
	if doc.AuthorizationEndpoint == "" || doc.TokenEndpoint == "" {
		return nil, errors.New("oidc: discovery document missing required endpoints")
	}

	p.mu.Lock()
	p.discovery = &doc
	p.discoveryExp = now.Add(15 * time.Minute)
	p.mu.Unlock()
	return &doc, nil
}

type oauthTokenResponse struct {
	AccessToken string `json:"access_token"`
	IDToken     string `json:"id_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
	Error       string `json:"error"`
	ErrorDesc   string `json:"error_description"`
}

func (p *OIDCProvider) exchangeToken(ctx context.Context, tokenEndpoint, code, verifier string) (*oauthTokenResponse, error) {
	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	form.Set("redirect_uri", p.cfg.RedirectURL)
	form.Set("client_id", p.cfg.ClientID)
	form.Set("code_verifier", verifier)
	if strings.TrimSpace(p.cfg.ClientSecret) != "" {
		form.Set("client_secret", p.cfg.ClientSecret)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("oidc: token exchange failed: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}

	var tok oauthTokenResponse
	_ = json.Unmarshal(body, &tok)
	if resp.StatusCode != http.StatusOK || tok.Error != "" {
		msg := tok.Error
		if tok.ErrorDesc != "" {
			msg += ": " + tok.ErrorDesc
		}
		if msg == "" {
			msg = fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		return nil, fmt.Errorf("oidc: token endpoint error: %s", msg)
	}
	return &tok, nil
}

func (p *OIDCProvider) verifyIDToken(ctx context.Context, doc *discoveryDoc, rawIDToken, expectedNonce string) (jwt.MapClaims, error) {
	claims := jwt.MapClaims{}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{"RS256", "RS384", "RS512", "ES256", "ES384", "ES512"}),
		jwt.WithTimeFunc(p.nowFn),
	)

	tok, err := parser.ParseWithClaims(rawIDToken, claims, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		return p.resolveJWKSKey(ctx, doc.JWKSURI, kid)
	})
	if err != nil || !tok.Valid {
		return nil, fmt.Errorf("%w: %v", ErrInvalidIDToken, err)
	}

	// Verify issuer matches discovered issuer (or configured IssuerURL).
	expectedIss := strings.TrimRight(doc.Issuer, "/")
	if expectedIss == "" {
		expectedIss = strings.TrimRight(p.cfg.IssuerURL, "/")
	}
	actualIss := strings.TrimRight(claimString(claims["iss"]), "/")
	if expectedIss != "" && actualIss != expectedIss {
		return nil, fmt.Errorf("%w: issuer mismatch (got %q want %q)", ErrInvalidIDToken, actualIss, expectedIss)
	}

	// Verify audience contains client_id.
	if !audienceContains(claims["aud"], p.cfg.ClientID) {
		return nil, fmt.Errorf("%w: audience does not include client_id %q", ErrInvalidIDToken, p.cfg.ClientID)
	}

	// Verify nonce matches to prevent token injection / replay.
	actualNonce := claimString(claims["nonce"])
	if expectedNonce != "" && actualNonce != expectedNonce {
		return nil, fmt.Errorf("%w: nonce mismatch", ErrInvalidIDToken)
	}

	return claims, nil
}

func (p *OIDCProvider) resolveJWKSKey(ctx context.Context, jwksURI, kid string) (any, error) {
	if strings.TrimSpace(jwksURI) == "" {
		return nil, errors.New("oidc: jwks_uri is empty in discovery document")
	}
	if key, ok := p.cachedJWK(kid); ok {
		return key, nil
	}
	if err := p.refreshJWKS(ctx, jwksURI); err != nil {
		return nil, err
	}
	if key, ok := p.cachedJWK(kid); ok {
		return key, nil
	}
	return nil, fmt.Errorf("oidc: signing key kid=%q not found in JWKS", kid)
}

func (p *OIDCProvider) cachedJWK(kid string) (any, bool) {
	now := p.nowFn()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.jwks == nil || !now.Before(p.jwksExp) {
		return nil, false
	}
	if kid != "" {
		if k, ok := p.jwks[kid]; ok {
			return k, true
		}
	}
	if len(p.jwks) == 1 {
		for _, k := range p.jwks {
			return k, true
		}
	}
	return nil, false
}

func (p *OIDCProvider) refreshJWKS(ctx context.Context, jwksURI string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURI, nil)
	if err != nil {
		return err
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("oidc: fetch jwks failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("oidc: jwks returned HTTP %d", resp.StatusCode)
	}
	var doc jwksDoc
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc); err != nil {
		return fmt.Errorf("oidc: decode jwks: %w", err)
	}

	parsed := make(map[string]any, len(doc.Keys))
	for _, k := range doc.Keys {
		pub, err := parseJWKPublicKey(k)
		if err != nil {
			continue
		}
		parsed[k.Kid] = pub
	}
	if len(parsed) == 0 {
		return errors.New("oidc: no usable public keys in JWKS")
	}

	p.mu.Lock()
	p.jwks = parsed
	p.jwksExp = p.nowFn().Add(15 * time.Minute)
	p.mu.Unlock()
	return nil
}

func parseJWKPublicKey(k jwkKey) (any, error) {
	switch strings.ToUpper(k.Kty) {
	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil {
			return nil, err
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil {
			return nil, err
		}
		n := new(big.Int).SetBytes(nBytes)
		e := int(new(big.Int).SetBytes(eBytes).Int64())
		if e <= 0 {
			return nil, errors.New("invalid RSA exponent")
		}
		return &rsa.PublicKey{N: n, E: e}, nil

	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return nil, fmt.Errorf("unsupported EC curve %q", k.Crv)
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil {
			return nil, err
		}
		yBytes, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil {
			return nil, err
		}
		return &ecdsa.PublicKey{
			Curve: curve,
			X:     new(big.Int).SetBytes(xBytes),
			Y:     new(big.Int).SetBytes(yBytes),
		}, nil

	default:
		return nil, fmt.Errorf("unsupported JWK kty %q", k.Kty)
	}
}

func (p *OIDCProvider) fetchUserInfo(ctx context.Context, endpoint, accessToken string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Accept", "application/json")
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("userinfo HTTP %d", resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *OIDCProvider) pruneExpiredStatesLocked(now time.Time) {
	for k, v := range p.states {
		if now.After(v.ExpiresAt) {
			delete(p.states, k)
		}
	}
}

func computePKCES256(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func randomURLSafeToken(numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func sanitizeReturnTo(raw string) string {
	s := strings.TrimSpace(raw)
	// Allow only local relative paths to prevent open redirect attacks.
	if s == "" || !strings.HasPrefix(s, "/") || strings.HasPrefix(s, "//") {
		return "/"
	}
	return s
}

func sanitizeUsername(raw string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' || r == '.' {
			b.WriteRune(r)
		}
	}
	out := b.String()
	if out == "" {
		return "oidc_user"
	}
	if len(out) > 60 {
		out = out[:60]
	}
	return out
}

func claimString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func audienceContains(aud any, clientID string) bool {
	switch x := aud.(type) {
	case string:
		return x == clientID
	case []any:
		for _, item := range x {
			if s, ok := item.(string); ok && s == clientID {
				return true
			}
		}
	case []string:
		for _, s := range x {
			if s == clientID {
				return true
			}
		}
	}
	return false
}

// extractClaimStrings navigates dotted claim paths (e.g. "realm_access.roles" or "groups") and extracts strings.
func extractClaimStrings(claims map[string]any, claimPath string) []string {
	if len(claims) == 0 {
		return nil
	}
	parts := strings.Split(strings.TrimSpace(claimPath), ".")
	var cur any = claims
	for _, part := range parts {
		if part == "" {
			continue
		}
		m, ok := cur.(map[string]any)
		if !ok {
			if mc, ok2 := cur.(jwt.MapClaims); ok2 {
				m = map[string]any(mc)
			} else {
				return nil
			}
		}
		cur, ok = m[part]
		if !ok {
			return nil
		}
	}

	switch v := cur.(type) {
	case string:
		var out []string
		for _, s := range strings.Split(v, ",") {
			if t := strings.TrimSpace(s); t != "" {
				out = append(out, t)
			}
		}
		return out
	case []string:
		return append([]string(nil), v...)
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	default:
		return nil
	}
}
