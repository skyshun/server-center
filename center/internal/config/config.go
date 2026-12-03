package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"server-center/center/internal/auth"
	"server-center/pkg/crypto"
	"server-center/pkg/envfile"
	"server-center/pkg/transport"
)

// Config defines Control Center runtime configuration (center.yaml).
type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Database  DatabaseConfig  `yaml:"database"`
	Auth      AuthConfig      `yaml:"auth"`
	Heartbeat HeartbeatConfig `yaml:"heartbeat"`
}

// ServerConfig configures HTTP (REST/SSE/UI/WS) and gRPC listeners.
type ServerConfig struct {
	HTTPAddr      string              `yaml:"http_addr"`
	GRPCAddr      string              `yaml:"grpc_addr"`
	PublicBaseURL string              `yaml:"public_base_url"`
	ReleasesDir   string              `yaml:"releases_dir"`
	GRPCTLS       transport.TLSConfig `yaml:"grpc_tls"`
}

// DatabaseConfig configures GORM storage engine (sqlite / mysql / postgres).
type DatabaseConfig struct {
	Driver string `yaml:"driver"`
	DSN    string `yaml:"dsn"`
}

// AuthConfig configures JWT signing, encryption master key, OIDC SSO, and initial seed credentials.
type AuthConfig struct {
	JWTSecret             string          `yaml:"jwt_secret"`
	MasterKey             string          `yaml:"master_key"`
	TokenTTLHours         int             `yaml:"token_ttl_hours"`
	DefaultAdminUser      string          `yaml:"default_admin_user"`
	DefaultAdminPassword  string          `yaml:"default_admin_password"`
	DefaultBootstrapToken string          `yaml:"default_bootstrap_token"`
	OIDC                  auth.OIDCConfig `yaml:"oidc"`
}

// HeartbeatConfig controls Agent heartbeat cadence and offline detection thresholds.
type HeartbeatConfig struct {
	IntervalSec         int `yaml:"interval_sec"`
	MetricsSec          int `yaml:"metrics_sec"`
	OfflineThresholdSec int `yaml:"offline_threshold_sec"`
	SweepIntervalSec    int `yaml:"sweep_interval_sec"`
}

// Default returns out-of-the-box local/dev configuration using pure-Go SQLite.
func Default() Config {
	return Config{
		Server: ServerConfig{
			HTTPAddr:      ":8080",
			GRPCAddr:      ":9090",
			PublicBaseURL: "http://127.0.0.1:8080",
			ReleasesDir:   "./data/releases",
		},
		Database: DatabaseConfig{
			Driver: "sqlite",
			DSN:    "./data/center.db",
		},
		Auth: AuthConfig{
			JWTSecret:             "sc-dev-jwt-secret-change-in-production",
			MasterKey:             "sc-dev-master-key-change-in-production",
			TokenTTLHours:         24,
			DefaultAdminUser:      "admin",
			DefaultAdminPassword:  "admin123",
			DefaultBootstrapToken: "",
		},
		Heartbeat: HeartbeatConfig{
			IntervalSec:         10,
			MetricsSec:          15,
			OfflineThresholdSec: 30,
			SweepIntervalSec:    5,
		},
	}
}

// Load reads optional .env file, overlays center.yaml (if path != "") over defaults, and applies environment overrides.
func Load(path string) (Config, error) {
	envfile.LoadDefault(path)
	cfg := Default()
	if strings.TrimSpace(path) != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read center config %s: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse center config %s: %w", path, err)
		}
	}

	applyEnvOverrides(&cfg)
	if strings.TrimSpace(cfg.Auth.JWTSecret) == "" {
		if tok, err := crypto.GenerateRandomToken("jwt_", 24); err == nil {
			cfg.Auth.JWTSecret = tok
		}
	}
	if cfg.Auth.TokenTTLHours <= 0 {
		cfg.Auth.TokenTTLHours = 24
	}
	if cfg.Heartbeat.IntervalSec <= 0 {
		cfg.Heartbeat.IntervalSec = 10
	}
	if cfg.Heartbeat.MetricsSec <= 0 {
		cfg.Heartbeat.MetricsSec = 15
	}
	if cfg.Heartbeat.OfflineThresholdSec <= 0 {
		cfg.Heartbeat.OfflineThresholdSec = 30
	}
	if cfg.Heartbeat.SweepIntervalSec <= 0 {
		cfg.Heartbeat.SweepIntervalSec = 5
	}
	return cfg, nil
}

// OfflineThreshold returns the duration after which a silent node is marked OFFLINE.
func (h HeartbeatConfig) OfflineThreshold() time.Duration {
	return time.Duration(h.OfflineThresholdSec) * time.Second
}

// SweepInterval returns how often Center sweeps for stale heartbeats.
func (h HeartbeatConfig) SweepInterval() time.Duration {
	return time.Duration(h.SweepIntervalSec) * time.Second
}

// TokenTTL returns web console JWT expiration duration.
func (a AuthConfig) TokenTTL() time.Duration {
	return time.Duration(a.TokenTTLHours) * time.Hour
}

func applyEnvOverrides(cfg *Config) {
	if v := strings.TrimSpace(os.Getenv("SC_CENTER_HTTP_ADDR")); v != "" {
		cfg.Server.HTTPAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_CENTER_GRPC_ADDR")); v != "" {
		cfg.Server.GRPCAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_CENTER_DB_DRIVER")); v != "" {
		cfg.Database.Driver = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_CENTER_DB_DSN")); v != "" {
		cfg.Database.DSN = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_JWT_SECRET")); v != "" {
		cfg.Auth.JWTSecret = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_MASTER_KEY")); v != "" {
		cfg.Auth.MasterKey = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_ADMIN_USER")); v != "" {
		cfg.Auth.DefaultAdminUser = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_ADMIN_PASSWORD")); v != "" {
		cfg.Auth.DefaultAdminPassword = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_BOOTSTRAP_TOKEN")); v != "" {
		cfg.Auth.DefaultBootstrapToken = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_PUBLIC_BASE_URL")); v != "" {
		cfg.Server.PublicBaseURL = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_RELEASES_DIR")); v != "" {
		cfg.Server.ReleasesDir = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_OIDC_ENABLED")); v != "" {
		cfg.Auth.OIDC.Enabled = strings.EqualFold(v, "true") || v == "1"
	}
	if v := strings.TrimSpace(os.Getenv("SC_OIDC_ISSUER_URL")); v != "" {
		cfg.Auth.OIDC.IssuerURL = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_OIDC_CLIENT_ID")); v != "" {
		cfg.Auth.OIDC.ClientID = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_OIDC_CLIENT_SECRET")); v != "" {
		cfg.Auth.OIDC.ClientSecret = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_OIDC_REDIRECT_URL")); v != "" {
		cfg.Auth.OIDC.RedirectURL = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_OIDC_DEFAULT_ROLE")); v != "" {
		cfg.Auth.OIDC.DefaultRole = v
	}
}
