package processdriver

import (
	"context"
	"errors"
	"strings"
)

// State represents the normalized lifecycle state of a managed process.
type State string

const (
	StateStopped  State = "STOPPED"
	StateStarting State = "STARTING"
	StateRunning  State = "RUNNING"
	StateBackoff  State = "BACKOFF"
	StateStopping State = "STOPPING"
	StateExited   State = "EXITED"
	StateFatal    State = "FATAL"
	StateUnknown  State = "UNKNOWN"
)

// Common sentinel errors returned by ProcessDriver implementations.
var (
	ErrNotFound          = errors.New("processdriver: process not found")
	ErrInvalidName       = errors.New("processdriver: invalid process name")
	ErrInvalidConfigPath = errors.New("processdriver: invalid config path")
	ErrInvalidStream     = errors.New("processdriver: invalid log stream")
	ErrLogNotConfigured  = errors.New("processdriver: log file not configured")
	ErrUnavailable       = errors.New("processdriver: driver unavailable")
	ErrProtectedUnit     = errors.New("processdriver: protected system unit cannot be stopped or modified remotely")
)

// Process describes the runtime status and log locations of a managed process.
type Process struct {
	Driver        string  `json:"driver"`
	Name          string  `json:"name"`
	Group         string  `json:"group"`
	State         State   `json:"state"`
	PID           int32   `json:"pid"`
	UptimeSec     int64   `json:"uptime_sec"`
	CPUPercent    float64 `json:"cpu_percent"`
	RSSBytes      uint64  `json:"rss_bytes"`
	StdoutLogfile string  `json:"stdout_logfile"`
	StderrLogfile string  `json:"stderr_logfile"`
	Description   string  `json:"description"`
}

// FullName returns the canonical identifier for a process:
// systemd units always use their real unit name (without a "group:" prefix),
// while supervisor/mock processes use "group:name" when Group is set.
func (p Process) FullName() string {
	if strings.EqualFold(p.Driver, "systemd") {
		return p.Name
	}
	if p.Group == "" || strings.HasPrefix(p.Name, p.Group+":") {
		return p.Name
	}
	return p.Group + ":" + p.Name
}

// ParseState normalizes a raw state string into a typed State value.
func ParseState(raw string) State {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case string(StateStopped):
		return StateStopped
	case string(StateStarting):
		return StateStarting
	case string(StateRunning):
		return StateRunning
	case string(StateBackoff):
		return StateBackoff
	case string(StateStopping):
		return StateStopping
	case string(StateExited):
		return StateExited
	case string(StateFatal):
		return StateFatal
	default:
		return StateUnknown
	}
}

// NormalizeStream validates and normalizes a log stream selector ("stdout" or "stderr").
func NormalizeStream(stream string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(stream)) {
	case "", "stdout":
		return "stdout", nil
	case "stderr":
		return "stderr", nil
	default:
		return "", ErrInvalidStream
	}
}

// ProcessDriver abstracts process management backends (Supervisor, Systemd, Mock, etc.).
type ProcessDriver interface {
	// Name returns the unique driver identifier, e.g. "supervisor", "systemd", "mock".
	Name() string

	// Available probes whether the host currently supports this driver (e.g. socket accessible).
	Available(ctx context.Context) bool

	// List returns all managed processes and their current state.
	List(ctx context.Context) ([]Process, error)

	// Start / Stop / Restart control a single process or a process group (supports "group:*" syntax).
	Start(ctx context.Context, name string, wait bool) error
	Stop(ctx context.Context, name string, wait bool) error
	Restart(ctx context.Context, name string) error

	// Reload triggers configuration reread and applies added/changed/removed groups.
	Reload(ctx context.Context) (added, changed, removed []string, err error)

	// WriteConfig atomically writes a managed config file inside the sandboxed config directory
	// and optionally triggers Reload.
	WriteConfig(ctx context.Context, fileName string, content []byte, autoReload bool) error

	// DeleteConfig safely removes a managed config file inside the sandboxed config directory
	// and optionally triggers Reload (stopping & removing affected programs/services immediately).
	DeleteConfig(ctx context.Context, fileName string, autoReload bool) error

	// ResolveLogPath returns the real host log path for a process's stdout or stderr stream.
	ResolveLogPath(ctx context.Context, name string, stream string) (string, error)
}
