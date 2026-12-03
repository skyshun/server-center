package supervisor

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"server-center/pkg/processdriver"
)

const DriverName = "supervisor"

// Config configures SupervisorDriver.
type Config struct {
	// SocketPath is the Supervisor Unix Domain Socket path (default: /var/run/supervisor.sock).
	SocketPath string
	// ConfDir is the sandboxed directory for WriteConfig (default: /etc/supervisor/conf.d).
	ConfDir string
	// Timeout is the per-RPC timeout when ctx has no shorter deadline (default: 15s).
	Timeout time.Duration
	// Username and Password are optional Basic Auth credentials if supervisor unix_http_server requires them.
	Username string
	Password string
	// HTTPClient optionally overrides the internal Unix socket HTTP client (primarily for testing).
	HTTPClient *http.Client
}

// SupervisorDriver implements processdriver.ProcessDriver over Supervisor's local Unix socket XML-RPC API.
type SupervisorDriver struct {
	cfg Config
	rpc *xmlrpcClient
}

// New creates a SupervisorDriver with sensible Linux defaults.
func New(cfg Config) *SupervisorDriver {
	if strings.TrimSpace(cfg.SocketPath) == "" {
		cfg.SocketPath = DefaultSocketPath
	}
	if strings.TrimSpace(cfg.ConfDir) == "" {
		cfg.ConfDir = DefaultConfDir
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 15 * time.Second
	}
	return &SupervisorDriver{
		cfg: cfg,
		rpc: newUnixXMLRPCClient(cfg.SocketPath, cfg.Timeout, cfg.Username, cfg.Password, cfg.HTTPClient),
	}
}

// Name returns "supervisor".
func (d *SupervisorDriver) Name() string {
	return DriverName
}

// Available probes whether the Supervisor Unix socket is reachable and responds to getState.
func (d *SupervisorDriver) Available(ctx context.Context) bool {
	if d.cfg.HTTPClient == nil {
		if _, err := os.Stat(d.cfg.SocketPath); err != nil {
			return false
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	_, err := d.rpc.Call(probeCtx, "supervisor.getState")
	return err == nil
}

// List retrieves all managed processes from supervisord.
func (d *SupervisorDriver) List(ctx context.Context) ([]processdriver.Process, error) {
	raw, err := d.rpc.Call(ctx, "supervisor.getAllProcessInfo")
	if err != nil {
		return nil, err
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("supervisor.getAllProcessInfo: unexpected response type %T", raw)
	}

	procs := make([]processdriver.Process, 0, len(items))
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		procs = append(procs, mapProcessInfo(m))
	}
	sort.Slice(procs, func(i, j int) bool {
		return procs[i].FullName() < procs[j].FullName()
	})
	return procs, nil
}

// Start starts a single process ("group:name" or "name") or a process group ("group:*").
func (d *SupervisorDriver) Start(ctx context.Context, name string, wait bool) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return processdriver.ErrInvalidName
	}
	if group, isGroup := parseGroupWildcard(name); isGroup {
		raw, err := d.rpc.Call(ctx, "supervisor.startProcessGroup", group, wait)
		if err != nil {
			return mapSupervisorErr(err)
		}
		return checkGroupActionResults("startProcessGroup", raw, false)
	}
	_, err := d.rpc.Call(ctx, "supervisor.startProcess", name, wait)
	return mapSupervisorErr(err)
}

// Stop stops a single process ("group:name" or "name") or a process group ("group:*").
func (d *SupervisorDriver) Stop(ctx context.Context, name string, wait bool) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return processdriver.ErrInvalidName
	}
	if group, isGroup := parseGroupWildcard(name); isGroup {
		raw, err := d.rpc.Call(ctx, "supervisor.stopProcessGroup", group, wait)
		if err != nil {
			return mapSupervisorErr(err)
		}
		return checkGroupActionResults("stopProcessGroup", raw, false)
	}
	_, err := d.rpc.Call(ctx, "supervisor.stopProcess", name, wait)
	return mapSupervisorErr(err)
}

// Restart stops (ignoring NOT_RUNNING) and starts a single process or process group.
func (d *SupervisorDriver) Restart(ctx context.Context, name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return processdriver.ErrInvalidName
	}
	if group, isGroup := parseGroupWildcard(name); isGroup {
		raw, err := d.rpc.Call(ctx, "supervisor.stopProcessGroup", group, true)
		if err != nil && !IsFault(err, FaultNotRunning) {
			return mapSupervisorErr(err)
		}
		if err == nil {
			if checkErr := checkGroupActionResults("stopProcessGroup", raw, true); checkErr != nil {
				return checkErr
			}
		}
		rawStart, err := d.rpc.Call(ctx, "supervisor.startProcessGroup", group, true)
		if err != nil {
			return mapSupervisorErr(err)
		}
		return checkGroupActionResults("startProcessGroup", rawStart, false)
	}

	if _, err := d.rpc.Call(ctx, "supervisor.stopProcess", name, true); err != nil && !IsFault(err, FaultNotRunning) {
		return mapSupervisorErr(err)
	}
	_, err := d.rpc.Call(ctx, "supervisor.startProcess", name, true)
	return mapSupervisorErr(err)
}

// Reload runs Supervisor's canonical reread + update workflow:
// reloadConfig -> stop/remove removed groups -> stop/remove/add changed groups -> add added groups.
func (d *SupervisorDriver) Reload(ctx context.Context) (added, changed, removed []string, err error) {
	raw, err := d.rpc.Call(ctx, "supervisor.reloadConfig")
	if err != nil {
		return nil, nil, nil, err
	}
	outer, ok := raw.([]any)
	if !ok || len(outer) == 0 {
		return nil, nil, nil, fmt.Errorf("supervisor.reloadConfig: unexpected response shape %T", raw)
	}
	triplets, ok := outer[0].([]any)
	if !ok || len(triplets) < 3 {
		return nil, nil, nil, fmt.Errorf("supervisor.reloadConfig: expected [added, changed, removed]")
	}

	added = asStringSlice(triplets[0])
	changed = asStringSlice(triplets[1])
	removed = asStringSlice(triplets[2])

	for _, group := range removed {
		if _, stopErr := d.rpc.Call(ctx, "supervisor.stopProcessGroup", group, true); stopErr != nil && !IsFault(stopErr, FaultNotRunning) && !IsFault(stopErr, FaultBadName) {
			return added, changed, removed, fmt.Errorf("stop removed group %q: %w", group, stopErr)
		}
		if _, rmErr := d.rpc.Call(ctx, "supervisor.removeProcessGroup", group); rmErr != nil && !IsFault(rmErr, FaultBadName) {
			return added, changed, removed, fmt.Errorf("remove group %q: %w", group, rmErr)
		}
	}

	for _, group := range changed {
		if _, stopErr := d.rpc.Call(ctx, "supervisor.stopProcessGroup", group, true); stopErr != nil && !IsFault(stopErr, FaultNotRunning) && !IsFault(stopErr, FaultBadName) {
			return added, changed, removed, fmt.Errorf("stop changed group %q: %w", group, stopErr)
		}
		if _, rmErr := d.rpc.Call(ctx, "supervisor.removeProcessGroup", group); rmErr != nil && !IsFault(rmErr, FaultBadName) {
			return added, changed, removed, fmt.Errorf("remove changed group %q: %w", group, rmErr)
		}
		if _, addErr := d.rpc.Call(ctx, "supervisor.addProcessGroup", group); addErr != nil && !IsFault(addErr, FaultAlreadyAdded) {
			return added, changed, removed, fmt.Errorf("re-add changed group %q: %w", group, addErr)
		}
	}

	for _, group := range added {
		if _, addErr := d.rpc.Call(ctx, "supervisor.addProcessGroup", group); addErr != nil && !IsFault(addErr, FaultAlreadyAdded) {
			return added, changed, removed, fmt.Errorf("add group %q: %w", group, addErr)
		}
	}

	return added, changed, removed, nil
}

// WriteConfig validates fileName inside ConfDir (blocking path traversal and symlinks),
// writes atomically via temp file + rename, and optionally runs Reload.
func (d *SupervisorDriver) WriteConfig(ctx context.Context, fileName string, content []byte, autoReload bool) error {
	if _, err := processdriver.WriteConfigAtomic(d.cfg.ConfDir, fileName, content); err != nil {
		return err
	}
	if autoReload {
		if _, _, _, err := d.Reload(ctx); err != nil {
			return fmt.Errorf("config written but reload failed: %w", err)
		}
	}
	return nil
}

// DeleteConfig validates and removes a managed Supervisor config file inside ConfDir,
// then runs Reload (supervisorctl reread + update: stops & removes dropped groups immediately).
func (d *SupervisorDriver) DeleteConfig(ctx context.Context, fileName string, autoReload bool) error {
	if _, err := processdriver.DeleteConfigAtomic(d.cfg.ConfDir, fileName); err != nil {
		return err
	}
	if autoReload {
		if _, _, _, err := d.Reload(ctx); err != nil {
			return fmt.Errorf("config deleted but reload failed: %w", err)
		}
	}
	return nil
}

// ResolveLogPath resolves the host stdout or stderr logfile path of a managed process.
func (d *SupervisorDriver) ResolveLogPath(ctx context.Context, name string, stream string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", processdriver.ErrInvalidName
	}
	normStream, err := processdriver.NormalizeStream(stream)
	if err != nil {
		return "", err
	}

	var proc processdriver.Process
	raw, err := d.rpc.Call(ctx, "supervisor.getProcessInfo", name)
	if err == nil {
		m, ok := raw.(map[string]any)
		if !ok {
			return "", fmt.Errorf("supervisor.getProcessInfo: unexpected response type %T", raw)
		}
		proc = mapProcessInfo(m)
	} else if IsFault(err, FaultBadName) {
		// Fallback to listing and matching by Name or Group:Name.
		procs, listErr := d.List(ctx)
		if listErr != nil {
			return "", listErr
		}
		found := false
		for _, p := range procs {
			if p.Name == name || p.FullName() == name {
				proc = p
				found = true
				break
			}
		}
		if !found {
			return "", fmt.Errorf("%w: %s", processdriver.ErrNotFound, name)
		}
	} else {
		return "", mapSupervisorErr(err)
	}

	logPath := proc.StdoutLogfile
	if normStream == "stderr" {
		logPath = proc.StderrLogfile
	}
	logPath = strings.TrimSpace(logPath)
	if logPath == "" || strings.EqualFold(logPath, "NONE") {
		return "", fmt.Errorf("%w: %s (%s)", processdriver.ErrLogNotConfigured, name, normStream)
	}
	return logPath, nil
}

func mapProcessInfo(m map[string]any) processdriver.Process {
	state := mapSupervisorState(asInt64(m["state"]), asString(m["statename"]))
	start := asInt64(m["start"])
	now := asInt64(m["now"])
	var uptime int64
	if state == processdriver.StateRunning && start > 0 && now >= start {
		uptime = now - start
	}
	return processdriver.Process{
		Driver:        DriverName,
		Name:          asString(m["name"]),
		Group:         asString(m["group"]),
		State:         state,
		PID:           int32(asInt64(m["pid"])),
		UptimeSec:     uptime,
		StdoutLogfile: asString(m["stdout_logfile"]),
		StderrLogfile: asString(m["stderr_logfile"]),
		Description:   asString(m["description"]),
	}
}

func mapSupervisorState(code int64, stateName string) processdriver.State {
	if stateName != "" {
		if parsed := processdriver.ParseState(stateName); parsed != processdriver.StateUnknown {
			return parsed
		}
	}
	switch code {
	case 0:
		return processdriver.StateStopped
	case 10:
		return processdriver.StateStarting
	case 20:
		return processdriver.StateRunning
	case 30:
		return processdriver.StateBackoff
	case 40:
		return processdriver.StateStopping
	case 100:
		return processdriver.StateExited
	case 200:
		return processdriver.StateFatal
	default:
		return processdriver.StateUnknown
	}
}

func parseGroupWildcard(name string) (string, bool) {
	if strings.HasSuffix(name, ":*") {
		group := strings.TrimSuffix(name, ":*")
		if group != "" {
			return group, true
		}
	}
	return "", false
}

func checkGroupActionResults(op string, raw any, ignoreNotRunning bool) error {
	items, ok := raw.([]any)
	if !ok {
		return nil
	}
	var errs []string
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		status := int(asInt64(m["status"]))
		if status == FaultSuccess || status == 0 {
			continue
		}
		if ignoreNotRunning && status == FaultNotRunning {
			continue
		}
		procName := asString(m["name"])
		group := asString(m["group"])
		desc := asString(m["description"])
		errs = append(errs, fmt.Sprintf("%s:%s status=%d (%s)", group, procName, status, desc))
	}
	if len(errs) > 0 {
		return fmt.Errorf("supervisor.%s partial failure: %s", op, strings.Join(errs, "; "))
	}
	return nil
}

func mapSupervisorErr(err error) error {
	if err == nil {
		return nil
	}
	if IsFault(err, FaultBadName) {
		return fmt.Errorf("%w: %v", processdriver.ErrNotFound, err)
	}
	return err
}
