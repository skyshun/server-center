package auth

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

const (
	purposeUser  = "console_user"
	purposeAgent = "agent_session"
)

// UserClaims represents an authenticated Web Console operator JWT payload.
type UserClaims struct {
	UserID   uint64 `json:"uid"`
	Username string `json:"usr"`
	Role     string `json:"role"`
	Purpose  string `json:"pur"`
	jwt.RegisteredClaims
}

// AgentClaims represents a short-lived Agent gRPC session JWT payload.
type AgentClaims struct {
	NodeID  string `json:"nid"`
	Purpose string `json:"pur"`
	jwt.RegisteredClaims
}

// Manager signs and verifies JWTs for Web Console users and Agent gRPC streams.
type Manager struct {
	secret        []byte
	userTokenTTL  time.Duration
	agentTokenTTL time.Duration
}

// NewManager creates an auth Manager with HS256 signing secret and token TTL.
func NewManager(secret string, userTTL time.Duration) *Manager {
	if strings.TrimSpace(secret) == "" {
		secret = "sc-fallback-dev-secret"
	}
	if userTTL <= 0 {
		userTTL = 24 * time.Hour
	}
	return &Manager{
		secret:        []byte(secret),
		userTokenTTL:  userTTL,
		agentTokenTTL: 24 * time.Hour,
	}
}

// IssueUserToken generates a signed JWT for an authenticated Web Console user.
func (m *Manager) IssueUserToken(userID uint64, username, role string) (string, time.Time, error) {
	now := time.Now()
	exp := now.Add(m.userTokenTTL)
	claims := UserClaims{
		UserID:   userID,
		Username: username,
		Role:     role,
		Purpose:  purposeUser,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   username,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := tok.SignedString(m.secret)
	if err != nil {
		return "", time.Time{}, err
	}
	return signed, exp, nil
}

// VerifyUserToken validates a Web Console user JWT and returns its claims.
func (m *Manager) VerifyUserToken(tokenStr string) (*UserClaims, error) {
	tokenStr = strings.TrimSpace(strings.TrimPrefix(tokenStr, "Bearer "))
	if tokenStr == "" {
		return nil, errors.New("empty token")
	}
	var claims UserClaims
	tok, err := jwt.ParseWithClaims(tokenStr, &claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method %v", t.Header["alg"])
		}
		return m.secret, nil
	})
	if err != nil || !tok.Valid || claims.Purpose != purposeUser {
		return nil, errors.New("invalid or expired user token")
	}
	return &claims, nil
}

// IssueAgentToken generates a signed session JWT for an authenticated Node Agent.
func (m *Manager) IssueAgentToken(nodeID string) (string, error) {
	now := time.Now()
	claims := AgentClaims{
		NodeID:  nodeID,
		Purpose: purposeAgent,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   nodeID,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(m.agentTokenTTL)),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return tok.SignedString(m.secret)
}

// VerifyAgentToken validates an Agent session JWT and returns its node_id claims.
func (m *Manager) VerifyAgentToken(tokenStr string) (*AgentClaims, error) {
	tokenStr = strings.TrimSpace(strings.TrimPrefix(tokenStr, "Bearer "))
	if tokenStr == "" {
		return nil, errors.New("empty agent token")
	}
	var claims AgentClaims
	tok, err := jwt.ParseWithClaims(tokenStr, &claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method %v", t.Header["alg"])
		}
		return m.secret, nil
	})
	if err != nil || !tok.Valid || claims.Purpose != purposeAgent || claims.NodeID == "" {
		return nil, errors.New("invalid or expired agent token")
	}
	return &claims, nil
}

// HashPassword computes a bcrypt hash for local user passwords.
func HashPassword(plain string) (string, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(plain), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// CheckPassword verifies a plaintext password against a bcrypt hash.
func CheckPassword(plain, hash string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(plain)) == nil
}
