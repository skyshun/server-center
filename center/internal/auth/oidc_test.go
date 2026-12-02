package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func jsonHTTPResponse(status int, v any) *http.Response {
	raw, _ := json.Marshal(v)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(raw)),
	}
}

func TestOIDCDiscoveryPKCEExchangeJWKSAndRoleMapping(t *testing.T) {
	ctx := context.Background()
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen rsa key: %v", err)
	}

	const issuer = "https://idp.internal.test/realms/prod"
	const clientID = "server-center-web"
	const kid = "rsa-key-2026"

	var (
		recordedChallenge string
		recordedNonce     string
		overrideNonce     string
	)

	mockClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/realms/prod/.well-known/openid-configuration":
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"issuer":                 issuer,
					"authorization_endpoint": issuer + "/protocol/openid-connect/auth",
					"token_endpoint":         issuer + "/protocol/openid-connect/token",
					"userinfo_endpoint":      issuer + "/protocol/openid-connect/userinfo",
					"jwks_uri":               issuer + "/protocol/openid-connect/certs",
				}), nil

			case "/realms/prod/protocol/openid-connect/certs":
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"keys": []map[string]any{
						{
							"kty": "RSA",
							"kid": kid,
							"use": "sig",
							"alg": "RS256",
							"n":   base64.RawURLEncoding.EncodeToString(privKey.N.Bytes()),
							"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(privKey.E)).Bytes()),
						},
					},
				}), nil

			case "/realms/prod/protocol/openid-connect/token":
				bodyBytes, _ := io.ReadAll(req.Body)
				form, _ := url.ParseQuery(string(bodyBytes))
				if form.Get("grant_type") != "authorization_code" || form.Get("client_id") != clientID {
					return jsonHTTPResponse(http.StatusBadRequest, map[string]string{"error": "invalid_request"}), nil
				}
				// Enforce PKCE S256 verification on the mock IdP side!
				verifier := form.Get("code_verifier")
				if computePKCES256(verifier) != recordedChallenge {
					return jsonHTTPResponse(http.StatusBadRequest, map[string]string{
						"error":             "invalid_grant",
						"error_description": "PKCE code_verifier mismatch",
					}), nil
				}
				tokNonce := recordedNonce
				if overrideNonce != "" {
					tokNonce = overrideNonce
				}
				tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"iss":                issuer,
					"sub":                "oidc-sub-9001",
					"aud":                clientID,
					"nonce":              tokNonce,
					"preferred_username": "alice.sre",
					"name":               "Alice SRE",
					"email":              "alice@example.com",
					"realm_access": map[string]any{
						"roles": []string{"developers", "platform-sre"},
					},
					"exp": time.Now().Add(5 * time.Minute).Unix(),
					"iat": time.Now().Unix(),
				})
				tok.Header["kid"] = kid
				signed, signErr := tok.SignedString(privKey)
				if signErr != nil {
					return nil, signErr
				}
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"access_token": "mock-access-token",
					"id_token":     signed,
					"token_type":   "Bearer",
				}), nil

			case "/realms/prod/protocol/openid-connect/userinfo":
				return jsonHTTPResponse(http.StatusOK, map[string]any{
					"sub": "oidc-sub-9001",
				}), nil
			}
			return jsonHTTPResponse(http.StatusNotFound, map[string]string{"error": "not_found"}), nil
		}),
	}

	provider := NewOIDCProvider(OIDCConfig{
		Enabled:      true,
		DisplayName:  "Keycloak SSO",
		IssuerURL:    issuer,
		ClientID:     clientID,
		ClientSecret: "conf-secret",
		RedirectURL:  "http://127.0.0.1:8080/api/v1/auth/oidc/callback",
		RoleClaim:    "realm_access.roles",
		RoleMapping: map[string]string{
			"platform-sre": "ops_engineer",
			"developers":   "viewer",
		},
		DefaultRole:     "viewer",
		AutoCreateUsers: true,
	}, mockClient)

	// 1. BeginAuth generates PKCE S256 challenge, nonce, and state.
	authURLStr, state, err := provider.BeginAuth(ctx, "/nodes")
	if err != nil {
		t.Fatalf("BeginAuth failed: %v", err)
	}
	u, err := url.Parse(authURLStr)
	if err != nil {
		t.Fatalf("parse authURL: %v", err)
	}
	q := u.Query()
	if q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" || q.Get("nonce") == "" {
		t.Fatalf("missing PKCE/nonce query params: %s", authURLStr)
	}
	recordedChallenge = q.Get("code_challenge")
	recordedNonce = q.Get("nonce")

	// 2. ExchangeCallback verifies PKCE, RSA JWKS signature, iss/aud/nonce, and maps highest-rank role.
	ident, returnTo, err := provider.ExchangeCallback(ctx, "auth-code-xyz", state)
	if err != nil {
		t.Fatalf("ExchangeCallback failed: %v", err)
	}
	if ident.Subject != "oidc-sub-9001" || ident.Username != "alice.sre" || ident.Email != "alice@example.com" {
		t.Fatalf("unexpected OIDCIdentity: %+v", ident)
	}
	if ident.MappedRole != "ops_engineer" {
		t.Fatalf("expected mapped role ops_engineer, got %q", ident.MappedRole)
	}
	if returnTo != "/nodes" {
		t.Fatalf("expected returnTo=/nodes, got %q", returnTo)
	}

	// 3. Replaying the same state must fail with ErrInvalidOIDCState.
	if _, _, err := provider.ExchangeCallback(ctx, "auth-code-xyz", state); !errors.Is(err, ErrInvalidOIDCState) {
		t.Fatalf("expected ErrInvalidOIDCState on replay, got %v", err)
	}

	// 4. Nonce mismatch in ID Token must be rejected.
	authURL2, state2, err := provider.BeginAuth(ctx, "https://evil.example.com")
	if err != nil {
		t.Fatalf("BeginAuth 2 failed: %v", err)
	}
	u2, _ := url.Parse(authURL2)
	recordedChallenge = u2.Query().Get("code_challenge")
	recordedNonce = u2.Query().Get("nonce")
	overrideNonce = "tampered-nonce"
	if _, _, err := provider.ExchangeCallback(ctx, "auth-code-2", state2); !errors.Is(err, ErrInvalidIDToken) {
		t.Fatalf("expected ErrInvalidIDToken on nonce mismatch, got %v", err)
	}
	overrideNonce = ""

	// Verify open-redirect protection on returnTo.
	if got := sanitizeReturnTo("https://evil.example.com"); got != "/" {
		t.Fatalf("expected open redirect sanitized to '/', got %q", got)
	}
}
