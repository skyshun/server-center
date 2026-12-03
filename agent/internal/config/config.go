package config

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"server-center/pkg/envfile"
	"server-center/pkg/transport"
)

// Config represents the complete configuration for server-agent (agent.yaml).
type Config struct {
	Center     CenterConfig     `yaml:"center"`
	Node       NodeConfig       `yaml:"node"`
	Storage    StorageConfig    `yaml:"storage"`
	Supervisor SupervisorConfig `yaml:"supervisor"`
	Systemd    SystemdConfig    `yaml:"systemd"`
	Mock       MockConfig       `yaml:"mock"`
	LogTail    LogTailConfig    `yaml:"log_tail"`
}

// CenterConfig configures how Agent connects and authenticates to Control Center.
type CenterConfig struct {
	GRPCAddr       string              `yaml:"grpc_addr"`
	TLSEnabled     bool                `yaml:"tls_enabled"`
	TLS            transport.TLSConfig `yaml:"tls"`
	WSFallbackURL  string              `yaml:"ws_fallback_url"`
	BootstrapToken string              `yaml:"bootstrap_token"`
	DialTimeoutSec int                 `yaml:"dial_timeout_sec"`
}

// NodeConfig configures host identity overrides and static labels.
type NodeConfig struct {
	HostnameOverride string            `yaml:"hostname_override"`
	Labels           map[string]string `yaml:"labels"`
	DiskPath         string            `yaml:"disk_path"`
}

// StorageConfig configures Agent's local bbolt database path.
type StorageConfig struct {
	BoltPath string `yaml:"bolt_path"`
}

// SupervisorConfig configures the Linux zero-port Supervisor Unix socket driver.
type SupervisorConfig struct {
	Enabled    bool   `yaml:"enabled"`
	SocketPath string `yaml:"socket_path"`
	ConfDir    string `yaml:"conf_dir"`
	ConfExt    string `yaml:"conf_ext"`
	Username   string `yaml:"username"`
	Password   string `yaml:"password"`
}

// SystemdConfig configures the Linux SystemdDriver extension.
type SystemdConfig struct {
	Enabled    bool   `yaml:"enabled"`
	UnitDir    string `yaml:"unit_dir"`
	UnitPrefix string `yaml:"unit_prefix"`
	UseUserBus bool   `yaml:"use_user_bus"`
}

// MockConfig configures the in-memory MockDriver (enabled by default on Windows dev hosts).
type MockConfig struct {
	Enabled       bool   `yaml:"enabled"`
	LogDir        string `yaml:"log_dir"`
	ConfDir       string `yaml:"conf_dir"`
	LogIntervalMs int    `yaml:"log_interval_ms"`
}

// LogTailConfig configures per-node live log tailer safety caps.
type LogTailConfig struct {
	MaxStreams int `yaml:"max_streams"`
	IdleTTLSec int `yaml:"idle_ttl_sec"`
}

// Default returns OS-appropriate default Agent configuration.
func Default() Config {
	isWin := runtime.GOOS == "windows"
	boltPath := "/var/lib/server-agent/agent.db"
	diskPath := "/"
	if isWin {
		boltPath = "./data/agent.db"
		diskPath = `C:\`
	}

	return Config{
		Center: CenterConfig{
			GRPCAddr:       "127.0.0.1:9090",
			TLSEnabled:     false,
			DialTimeoutSec: 10,
		},
		Node: NodeConfig{
			Labels:   map[string]string{"os_family": runtime.GOOS},
			DiskPath: diskPath,
		},
		Storage: StorageConfig{
			BoltPath: boltPath,
		},
		Supervisor: SupervisorConfig{
			Enabled:    !isWin,
			SocketPath: "/var/run/supervisor.sock",
			ConfDir:    "/etc/supervisor/conf.d",
			ConfExt:    ".conf",
		},
		Systemd: SystemdConfig{
			Enabled: !isWin,
			UnitDir: "/etc/systemd/system",
		},
		Mock: MockConfig{
			Enabled:       false,
			LogIntervalMs: 1000,
		},
		LogTail: LogTailConfig{
			MaxStreams: 8,
			IdleTTLSec: 1800,
		},
	}
}

// Load reads optional .env file, overlays agent.yaml (if path is non-empty) over defaults,
// and applies environment variable overrides.
func Load(path string) (Config, error) {
	envfile.LoadDefault(path)
	cfg := Default()
	if strings.TrimSpace(path) != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read agent config %s: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse agent config %s: %w", path, err)
		}
	}

	// Sync top-level tls_enabled convenience flag into nested TLSConfig.
	if cfg.Center.TLSEnabled && !cfg.Center.TLS.Enabled {
		cfg.Center.TLS.Enabled = true
	}

	applyEnvOverrides(&cfg)
	if cfg.Node.Labels == nil {
		cfg.Node.Labels = map[string]string{}
	}
	if cfg.Center.DialTimeoutSec <= 0 {
		cfg.Center.DialTimeoutSec = 10
	}
	if cfg.LogTail.MaxStreams <= 0 {
		cfg.LogTail.MaxStreams = 8
	}
	if cfg.LogTail.IdleTTLSec <= 0 {
		cfg.LogTail.IdleTTLSec = 1800
	}
	return cfg, nil
}

// DialTimeout returns the configured gRPC dial timeout duration.
func (c CenterConfig) DialTimeout() time.Duration {
	if c.DialTimeoutSec <= 0 {
		return 10 * time.Second
	}
	return time.Duration(c.DialTimeoutSec) * time.Second
}

// IdleTTL returns the configured log tail idle auto-reclaim timeout.
func (c LogTailConfig) IdleTTL() time.Duration {
	if c.IdleTTLSec <= 0 {
		return 30 * time.Minute
	}
	return time.Duration(c.IdleTTLSec) * time.Second
}

func applyEnvOverrides(cfg *Config) {
	if v := strings.TrimSpace(os.Getenv("SC_AGENT_GRPC_ADDR")); v != "" {
		cfg.Center.GRPCAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_AGENT_WS_URL")); v != "" {
		cfg.Center.WSFallbackURL = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_AGENT_BOOTSTRAP_TOKEN")); v != "" {
		cfg.Center.BootstrapToken = v
	} else if v := strings.TrimSpace(os.Getenv("SC_BOOTSTRAP_TOKEN")); v != "" {
		cfg.Center.BootstrapToken = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_AGENT_BOLT_PATH")); v != "" {
		cfg.Storage.BoltPath = v
	}
	if v := strings.TrimSpace(os.Getenv("SC_MOCK_ENABLED")); v != "" {
		cfg.Mock.Enabled = strings.EqualFold(v, "true") || v == "1"
	}
}
