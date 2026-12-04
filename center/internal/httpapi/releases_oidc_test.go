package httpapi_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/big"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"

	"server-center/center/internal/audit"
	"server-center/center/internal/auth"
	centercfg "server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/httpapi"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/rbac"
	"server-center/center/internal/release"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

type oidcRoundTripFunc func(*http.Request) (*http.Response, error)

func (f oidcRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type stubControlStream struct {
	grpc.ServerStream
	onSend func(*scv1.CenterControlFrame) error
}

func (s *stubControlStream) Send(frame *scv1.CenterControlFrame) error { return s.onSend(frame) }
func (s *stubControlStream) Recv() (*scv1.AgentControlFrame, error)    { return nil, nil }

func TestReleasesAndOIDCHTTPEndToEnd(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()
	if err := st.SeedDefaults(ctx, "admin", "admin123", "bt_test_token"); err != nil {
		t.Fatalf("seed defaults: %v", err)
	}

	// Setup mock OIDC IdP with real RSA-2048 JWKS signing.
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen rsa key: %v", err)
	}
	const issuer = "https://sso.internal.test"
	const clientID = "sc-console"
	var lastNonce string

	oidcClient := &http.Client{
		Transport: oidcRoundTripFunc(func(req *http.Request) (*http.Response, error) {
			respond := func(v any) *http.Response {
				raw, _ := json.Marshal(v)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(bytes.NewReader(raw)),
				}
			}
			switch req.URL.Path {
			case "/.well-known/openid-configuration":
				return respond(map[string]any{
					"issuer":                 issuer,
					"authorization_endpoint": issuer + "/authorize",
					"token_endpoint":         issuer + "/token",
					"jwks_uri":               issuer + "/jwks",
				}), nil
			case "/jwks":
				return respond(map[string]any{
					"keys": []map[string]any{{
						"kty": "RSA",
						"kid": "k1",
						"n":   base64.RawURLEncoding.EncodeToString(privKey.N.Bytes()),
						"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(privKey.E)).Bytes()),
					}},
				}), nil
			case "/token":
				tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
					"iss":                issuer,
					"sub":                "idp-user-42",
					"aud":                clientID,
					"nonce":              lastNonce,
					"preferred_username": "bob.ops",
					"name":               "Bob Ops",
					"email":              "bob@example.com",
					"groups":             []string{"sre-admins"},
					"exp":                time.Now().Add(5 * time.Minute).Unix(),
				})
				tok.Header["kid"] = "k1"
				signed, _ := tok.SignedString(privKey)
				return respond(map[string]any{
					"access_token": "acc-tok",
					"id_token":     signed,
				}), nil
			}
			return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(""))}, nil
		}),
	}

	oidcProvider := auth.NewOIDCProvider(auth.OIDCConfig{
		Enabled:         true,
		DisplayName:     "Corp SSO",
		IssuerURL:       issuer,
		ClientID:        clientID,
		RedirectURL:     "http://center.local/api/v1/auth/oidc/callback",
		RoleClaim:       "groups",
		RoleMapping:     map[string]string{"sre-admins": "super_admin"},
		DefaultRole:     "viewer",
		AutoCreateUsers: true,
	}, oidcClient)

	authMgr := auth.NewManager("jwt-secret-32", time.Hour)
	hub := eventhub.New(32)
	sessMgr := session.NewManager(st, hub, log.Default())
	broker := logbroker.New(sessMgr, 16)
	rbacEnf := rbac.New(st)
	auditRec := audit.New(st, hub)

	relMgr := release.NewManager(release.Options{
		Store:         st,
		Sessions:      sessMgr,
		ReleasesDir:   t.TempDir(),
		PublicBaseURL: "http://center.local",
		SigningKey:    "rel-signing-secret",
	})

	// Seed an online linux/amd64 node.
	node := &model.Node{
		ID:          "node-prod-1",
		Name:        "prod-1",
		Hostname:    "prod-1",
		PrimaryIP:   "10.0.1.1",
		IPAddrsJSON: "[]",
		DriversJSON: "[]",
		OSInfoJSON:  model.MarshalJSONString(model.NodeOSInfo{OS: "linux", Arch: "amd64"}, "{}"),
		LabelsJSON:  model.MarshalJSONString(map[string]string{"env": "prod"}, "{}"),
		Status:      model.NodeStatusOnline,
	}
	if err := st.UpsertNode(ctx, node); err != nil {
		t.Fatalf("upsert node: %v", err)
	}
	var dispatched []*scv1.CenterControlFrame
	sessMgr.Register("node-prod-1", &stubControlStream{
		onSend: func(f *scv1.CenterControlFrame) error {
			dispatched = append(dispatched, f)
			return nil
		},
	}, func() {})

	router := httpapi.NewRouter(httpapi.Dependencies{
		Config:         centercfg.Default(),
		Store:          st,
		Auth:           authMgr,
		OIDC:           oidcProvider,
		Sessions:       sessMgr,
		Hub:            hub,
		LogBroker:      broker,
		ReleaseManager: relMgr,
		RBAC:           rbacEnf,
		Audit:          auditRec,
	})

	// 1. Check public OIDC config discovery endpoint.
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/auth/oidc/config", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"enabled":true`) {
		t.Fatalf("oidc config failed: %d %s", rec.Code, rec.Body.String())
	}

	// 2. Start OIDC login (JSON mode) -> extract state & nonce -> complete callback -> receive Center JWT.
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/auth/oidc/login?format=json&return_to=/releases", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("oidc login failed: %d %s", rec.Code, rec.Body.String())
	}
	var loginStart struct {
		AuthorizeURL string `json:"authorize_url"`
		State        string `json:"state"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &loginStart)
	parsedAuthURL, _ := url.Parse(loginStart.AuthorizeURL)
	lastNonce = parsedAuthURL.Query().Get("nonce")

	rec = httptest.NewRecorder()
	cbReq := httptest.NewRequest(http.MethodGet, "/api/v1/auth/oidc/callback?format=json&code=abc&state="+url.QueryEscape(loginStart.State), nil)
	router.ServeHTTP(rec, cbReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("oidc callback failed: %d %s", rec.Code, rec.Body.String())
	}
	var cbResp struct {
		Token string     `json:"token"`
		User  model.User `json:"user"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &cbResp)
	if cbResp.Token == "" || cbResp.User.Username != "bob.ops" || cbResp.User.Role != "super_admin" {
		t.Fatalf("unexpected oidc callback response: %+v", cbResp)
	}

	// 3. Use OIDC-issued super_admin JWT to upload a multi-arch Agent release binary (> 256KB to verify audit middleware never truncates uploads).
	binContent := bytes.Repeat([]byte("ELF-agent-v3.2.0-binary-content\n"), 16*1024)
	expectedSum := sha256.Sum256(binContent)
	expectedSHA := hex.EncodeToString(expectedSum[:])

	var mpBuf bytes.Buffer
	mw := multipart.NewWriter(&mpBuf)
	_ = mw.WriteField("version", "v3.2.0")
	_ = mw.WriteField("os", "linux")
	_ = mw.WriteField("arch", "amd64")
	_ = mw.WriteField("release_notes", "OIDC + Release HTTP test")
	_ = mw.WriteField("gray_selector", `{"env":"prod"}`)
	fw, _ := mw.CreateFormFile("file", "server-agent-linux-amd64")
	_, _ = fw.Write(binContent)
	_ = mw.Close()

	upReq := httptest.NewRequest(http.MethodPost, "/api/v1/releases", &mpBuf)
	upReq.Header.Set("Content-Type", mw.FormDataContentType())
	upReq.Header.Set("Authorization", "Bearer "+cbResp.Token)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, upReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("upload release failed: %d %s", rec.Code, rec.Body.String())
	}
	var upResp struct {
		Release model.AgentRelease `json:"release"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &upResp)
	if upResp.Release.SHA256Hex != expectedSHA {
		t.Fatalf("unexpected release sha256: got %q want %q", upResp.Release.SHA256Hex, expectedSHA)
	}

	// 4. Trigger canary rollout -> receives 202 Accepted and dispatches SELF_UPGRADE with signed download URL.
	rolloutBody, _ := json.Marshal(map[string]any{
		"label_selector": map[string]string{"env": "prod"},
		"canary_count":   1,
	})
	roReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/v1/releases/%d/rollout", upResp.Release.ID), bytes.NewReader(rolloutBody))
	roReq.Header.Set("Content-Type", "application/json")
	roReq.Header.Set("Authorization", "Bearer "+cbResp.Token)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, roReq)
	if rec.Code != http.StatusAccepted || len(dispatched) != 1 {
		t.Fatalf("rollout failed: code=%d dispatched=%d body=%s", rec.Code, len(dispatched), rec.Body.String())
	}

	// 5. Verify Agent can download binary using the signed URL embedded in SelfUpgradeTarget, while unsigned download returns 401.
	signedURL, _ := url.Parse(dispatched[0].GetCommandReq().GetUpgradeTarget().GetDownloadUrl())
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, signedURL.RequestURI(), nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), binContent) || rec.Header().Get("X-Content-SHA256") != expectedSHA {
		t.Fatalf("signed release download failed: code=%d len=%d sha=%q", rec.Code, rec.Body.Len(), rec.Header().Get("X-Content-SHA256"))
	}

	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/releases/%d/download?exp=9999999999&sig=bad", upResp.Release.ID), nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for tampered download sig, got %d", rec.Code)
	}
}
