package systemd

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"server-center/pkg/processdriver"
)

// CommandRunner abstracts command execution (defaulting to exec.CommandContext) for cross-platform testing.
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) ([]byte, error)
}

type execRunner struct{}

func (execRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	// Force POSIX/C locale so systemctl output (timestamps, states, errors) is deterministic
	// on non-English Linux hosts (e.g. LANG=zh_CN.UTF-8).
	cmd.Env = append(os.Environ(), "LC_ALL=C", "LANG=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(out))
		if msg != "" {
			return out, fmt.Errorf("%s %s: %w (%s)", name, strings.Join(args, " "), err, msg)
		}
		return out, fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return out, nil
}

// Config configures the Linux SystemdDriver.
type Config struct {
	UnitDir       string        // Sandboxed directory for managed unit files (default: /etc/systemd/system)
	UnitPrefix    string        // Optional prefix filter for managed units (e.g. "app-" or "sc-")
	SystemctlPath string        // Path to systemctl binary (default: "systemctl")
	UseUserBus    bool          // If true, passes --user to systemctl
	Runner        CommandRunner // Optional command runner override (for unit tests)
}

// Driver implements processdriver.ProcessDriver for Linux systemd service units.
type Driver struct {
	unitDir       string
	unitPrefix    string
	systemctlPath string
	useUserBus    bool
	runner        CommandRunner
	customRunner  bool

	mu             sync.Mutex
	knownUnitFiles map[string]int64 // filename -> modtime unix nano, tracked across Reload calls
}

// New constructs a SystemdDriver with safe defaults.
func New(cfg Config) *Driver {
	unitDir := strings.TrimSpace(cfg.UnitDir)
	if unitDir == "" {
		unitDir = "/etc/systemd/system"
	}
	bin := strings.TrimSpace(cfg.SystemctlPath)
	if bin == "" {
		bin = "systemctl"
	}
	runner := cfg.Runner
	custom := runner != nil
	if runner == nil {
		runner = execRunner{}
	}
	d := &Driver{
		unitDir:        unitDir,
		unitPrefix:     strings.TrimSpace(cfg.UnitPrefix),
		systemctlPath:  bin,
		useUserBus:     cfg.UseUserBus,
		runner:         runner,
		customRunner:   custom,
		knownUnitFiles: make(map[string]int64),
	}
	d.knownUnitFiles = d.snapshotUnitFiles()
	return d
}

func (d *Driver) Name() string {
	return "systemd"
}

// Available reports whether systemd is reachable on this host.
func (d *Driver) Available(ctx context.Context) bool {
	if !d.customRunner && runtime.GOOS != "linux" {
		return false
	}
	if !d.customRunner && !d.useUserBus {
		if _, err := os.Stat("/run/systemd/system"); err != nil {
			return false
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err := d.systemctl(probeCtx, "--version")
	return err == nil
}

// List enumerates systemd service units (filtered by UnitPrefix when configured) with normalized state,
// PID, uptime, memory RSS, and configured stdout/stderr file log paths.
func (d *Driver) List(ctx context.Context) ([]processdriver.Process, error) {
	if !d.customRunner && runtime.GOOS != "linux" {
		return nil, processdriver.ErrUnavailable
	}

	args := []string{"list-units", "--type=service", "--all", "--no-pager", "--no-legend", "--plain"}
	if d.unitPrefix != "" {
		args = append(args, d.unitPrefix+"*.service")
	}
	raw, err := d.systemctl(ctx, args...)
	if err != nil {
		return nil, err
	}

	unitNames := parseUnitNames(raw, d.unitPrefix)
	if len(unitNames) == 0 {
		return []processdriver.Process{}, nil
	}

	showArgs := append([]string{
		"show",
		"--no-pager",
		"--property=Id,ActiveState,SubState,MainPID,ActiveEnterTimestamp,MemoryCurrent,StandardOutput,StandardError,Description",
	}, unitNames...)
	showRaw, err := d.systemctl(ctx, showArgs...)
	if err != nil {
		return nil, err
	}

	procs := parseShowOutput(showRaw, time.Now())
	sort.Slice(procs, func(i, j int) bool {
		return procs[i].Name < procs[j].Name
	})
	return procs, nil
}

func (d *Driver) Start(ctx context.Context, name string, wait bool) error {
	return d.controlUnits(ctx, "start", name, wait)
}

func (d *Driver) Stop(ctx context.Context, name string, wait bool) error {
	return d.controlUnits(ctx, "stop", name, wait)
}

func (d *Driver) Restart(ctx context.Context, name string) error {
	return d.controlUnits(ctx, "restart", name, true)
}

func (d *Driver) controlUnits(ctx context.Context, action, name string, wait bool) error {
	units, err := d.resolveTargetUnits(ctx, name)
	if err != nil {
		return err
	}
	nonBlock := !wait
	for _, unit := range units {
		if err := validateUnitAction(action, unit); err != nil {
			return err
		}
		// Restarting server-agent itself synchronously would terminate the agent mid-RPC
		// before it can report completion; enqueue non-blocking restart instead.
		if action == "restart" && isSelfAgentUnit(unit) {
			nonBlock = true
		}
	}
	args := []string{action}
	if nonBlock {
		args = append(args, "--no-block")
	}
	args = append(args, units...)
	_, err = d.systemctl(ctx, args...)
	return err
}

// Reload invokes `systemctl daemon-reload` and reports added, changed, and removed managed unit files.
func (d *Driver) Reload(ctx context.Context) (added, changed, removed []string, err error) {
	if _, err := d.systemctl(ctx, "daemon-reload"); err != nil {
		return nil, nil, nil, err
	}

	current := d.snapshotUnitFiles()
	d.mu.Lock()
	prev := d.knownUnitFiles
	d.knownUnitFiles = current
	d.mu.Unlock()

	for name, mtime := range current {
		oldMtime, existed := prev[name]
		if !existed {
			added = append(added, name)
		} else if oldMtime != mtime {
			changed = append(changed, name)
		}
	}
	for name := range prev {
		if _, exists := current[name]; !exists {
			removed = append(removed, name)
		}
	}
	sort.Strings(added)
	sort.Strings(changed)
	sort.Strings(removed)
	return added, changed, removed, nil
}

// WriteConfig validates fileName strictly (preventing path traversal and protected unit overwrites),
// checks minimal systemd unit syntax, atomically writes the unit file inside UnitDir with automatic
// rollback if daemon-reload fails, and optionally runs `systemctl daemon-reload` + `try-restart`.
func (d *Driver) WriteConfig(ctx context.Context, fileName string, content []byte, autoReload bool) error {
	cleanName, err := sanitizeUnitFileName(fileName)
	if err != nil {
		return err
	}
	if isProtectedSystemUnit(cleanName) || isPlatformCoreUnit(cleanName) {
		return fmt.Errorf("%w: %s", processdriver.ErrProtectedUnit, cleanName)
	}
	if err := validateUnitContent(content); err != nil {
		return err
	}
	if err := os.MkdirAll(d.unitDir, 0o755); err != nil {
		return fmt.Errorf("create systemd unit dir %s: %w", d.unitDir, err)
	}

	targetPath := filepath.Join(d.unitDir, cleanName)
	absDir, err := filepath.Abs(d.unitDir)
	if err != nil {
		return err
	}
	absTarget, err := filepath.Abs(targetPath)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(absDir, absTarget)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return processdriver.ErrInvalidConfigPath
	}

	prevBytes, prevErr := os.ReadFile(targetPath)
	hadPrev := prevErr == nil

	if err := writeUnitFileAtomic(d.unitDir, targetPath, content); err != nil {
		return err
	}

	if autoReload {
		_, _, _, err = d.Reload(ctx)
		if err != nil {
			// Roll back the modified/new file so a broken unit cannot linger on disk.
			if hadPrev {
				_ = writeUnitFileAtomic(d.unitDir, targetPath, prevBytes)
			} else {
				_ = os.Remove(targetPath)
			}
			_, _, _, _ = d.Reload(ctx)
			return fmt.Errorf("daemon-reload failed (rolled back %s): %w", cleanName, err)
		}
		// If the unit is already active, try-restart applies the updated unit definition immediately
		// without unexpectedly starting a stopped/new service, and surfaces restart errors.
		if _, err := d.systemctl(ctx, "try-restart", cleanName); err != nil {
			return fmt.Errorf("unit written and reloaded, but try-restart %s failed: %w", cleanName, err)
		}
	}
	return nil
}

func writeUnitFileAtomic(unitDir, targetPath string, content []byte) error {
	tmp, err := os.CreateTemp(unitDir, ".sc-unit-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp unit file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(content); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return fmt.Errorf("atomic rename unit file: %w", err)
	}
	cleanup = false
	return nil
}

// DeleteConfig stops & disables the systemd service unit, safely removes its unit file inside UnitDir,
// and triggers `systemctl daemon-reload` + `reset-failed` so changes take effect immediately.
func (d *Driver) DeleteConfig(ctx context.Context, fileName string, autoReload bool) error {
	cleanName, err := sanitizeUnitFileName(fileName)
	if err != nil {
		return err
	}
	if isProtectedSystemUnit(cleanName) || isPlatformCoreUnit(cleanName) {
		return fmt.Errorf("%w: %s", processdriver.ErrProtectedUnit, cleanName)
	}
	targetPath := filepath.Join(d.unitDir, cleanName)
	absDir, err := filepath.Abs(d.unitDir)
	if err != nil {
		return err
	}
	absTarget, err := filepath.Abs(targetPath)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(absDir, absTarget)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return processdriver.ErrInvalidConfigPath
	}

	// Best-effort stop & disable before deleting the unit file so the running workload exits cleanly.
	_, _ = d.systemctl(ctx, "stop", cleanName)
	_, _ = d.systemctl(ctx, "disable", cleanName)

	if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove systemd unit file: %w", err)
	}
	if autoReload {
		if _, _, _, err := d.Reload(ctx); err != nil {
			return fmt.Errorf("unit deleted but daemon-reload failed: %w", err)
		}
		_, _ = d.systemctl(ctx, "reset-failed", cleanName)
	}
	return nil
}

// ResolveLogPath inspects StandardOutput/StandardError properties for file:/ or append:/ paths.
func (d *Driver) ResolveLogPath(ctx context.Context, name, stream string) (string, error) {
	normStream, err := processdriver.NormalizeStream(stream)
	if err != nil {
		return "", err
	}
	unit, err := normalizeUnitName(name)
	if err != nil {
		return "", err
	}

	raw, err := d.systemctl(ctx, "show", "--no-pager", "--property=StandardOutput,StandardError", unit)
	if err != nil {
		return "", err
	}
	props := parseSingleShowBlock(raw)
	propKey := "StandardOutput"
	if normStream == "stderr" {
		propKey = "StandardError"
	}
	logPath := extractSystemdFileLogPath(props[propKey])
	if logPath == "" && normStream == "stderr" {
		logPath = extractSystemdFileLogPath(props["StandardOutput"])
	}
	if logPath == "" {
		return "", processdriver.ErrLogNotConfigured
	}
	return logPath, nil
}

func (d *Driver) systemctl(ctx context.Context, args ...string) ([]byte, error) {
	fullArgs := make([]string, 0, len(args)+1)
	if d.useUserBus {
		fullArgs = append(fullArgs, "--user")
	}
	fullArgs = append(fullArgs, args...)
	return d.runner.Run(ctx, d.systemctlPath, fullArgs...)
}

func (d *Driver) resolveTargetUnits(ctx context.Context, name string) ([]string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return nil, processdriver.ErrInvalidName
	}
	if strings.HasSuffix(trimmed, ":*") {
		prefix := strings.TrimSuffix(trimmed, ":*")
		if err := validateToken(prefix); err != nil {
			return nil, err
		}
		procs, err := d.List(ctx)
		if err != nil {
			return nil, err
		}
		var matched []string
		for _, p := range procs {
			if isProtectedSystemUnit(p.Name) || isPlatformCoreUnit(p.Name) {
				continue
			}
			if p.Group == prefix || strings.HasPrefix(p.Name, prefix+"-") || strings.HasPrefix(p.Name, prefix+":") {
				matched = append(matched, p.Name)
			}
		}
		if len(matched) == 0 {
			return nil, processdriver.ErrNotFound
		}
		return matched, nil
	}

	unit, err := normalizeUnitName(trimmed)
	if err != nil {
		return nil, err
	}
	return []string{unit}, nil
}

func (d *Driver) snapshotUnitFiles() map[string]int64 {
	res := make(map[string]int64)
	entries, err := os.ReadDir(d.unitDir)
	if err != nil {
		return res
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".service") {
			continue
		}
		if d.unitPrefix != "" && !strings.HasPrefix(name, d.unitPrefix) {
			continue
		}
		if info, err := entry.Info(); err == nil {
			res[name] = info.ModTime().UnixNano()
		}
	}
	return res
}

func sanitizeUnitFileName(fileName string) (string, error) {
	name := strings.TrimSpace(fileName)
	if name == "" {
		return "", processdriver.ErrInvalidConfigPath
	}
	if strings.ContainsAny(name, `/\:`+"\x00") || strings.Contains(name, "..") {
		return "", processdriver.ErrInvalidConfigPath
	}
	if !strings.HasSuffix(name, ".service") {
		name += ".service"
	}
	if err := validateToken(name); err != nil {
		return "", processdriver.ErrInvalidConfigPath
	}
	return name, nil
}

func normalizeUnitName(name string) (string, error) {
	clean := strings.TrimSpace(name)
	if clean == "" {
		return "", processdriver.ErrInvalidName
	}
	// Compatibility safeguard: strip legacy Supervisor-style "group:" prefixes
	// (e.g. "server:server-center.service" -> "server-center.service").
	if idx := strings.IndexByte(clean, ':'); idx > 0 {
		clean = strings.TrimSpace(clean[idx+1:])
	}
	if clean == "" || strings.ContainsRune(clean, ':') {
		return "", processdriver.ErrInvalidName
	}
	if err := validateToken(clean); err != nil {
		return "", processdriver.ErrInvalidName
	}
	if !strings.Contains(clean, ".") {
		clean += ".service"
	}
	return clean, nil
}

func validateToken(s string) error {
	if s == "" || strings.HasPrefix(s, "-") || strings.Contains(s, "..") {
		return errors.New("invalid systemd unit identifier")
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '-' || r == '_' || r == '.' || r == '@' {
			continue
		}
		return errors.New("invalid character in systemd unit identifier")
	}
	return nil
}

var protectedOSUnits = map[string]struct{}{
	"sshd.service":           {},
	"ssh.service":            {},
	"dbus.service":           {},
	"dbus-broker.service":    {},
	"network.service":        {},
	"networkmanager.service": {},
	"networking.service":     {},
	"firewalld.service":      {},
	"iptables.service":       {},
	"ip6tables.service":      {},
	"nftables.service":       {},
	"ufw.service":            {},
	"polkit.service":         {},
	"auditd.service":         {},
	"rsyslog.service":        {},
	"syslog.service":         {},
	"crond.service":          {},
	"cron.service":           {},
	"lvm2-lvmetad.service":   {},
	"multipathd.service":     {},
	"rpcbind.service":        {},
}

func isProtectedSystemUnit(unit string) bool {
	u := strings.ToLower(strings.TrimSpace(unit))
	if _, ok := protectedOSUnits[u]; ok {
		return true
	}
	return strings.HasPrefix(u, "systemd-") ||
		strings.HasPrefix(u, "getty@") ||
		strings.HasPrefix(u, "serial-getty@") ||
		strings.HasPrefix(u, "user@")
}

func isPlatformCoreUnit(unit string) bool {
	u := strings.ToLower(strings.TrimSpace(unit))
	return u == "server-agent.service" || u == "server-center.service"
}

func isSelfAgentUnit(unit string) bool {
	return strings.EqualFold(strings.TrimSpace(unit), "server-agent.service")
}

func validateUnitAction(action, unit string) error {
	act := strings.ToLower(strings.TrimSpace(action))
	if isProtectedSystemUnit(unit) && (act == "stop" || act == "restart") {
		return fmt.Errorf("%w: refusing to %s critical OS unit %s", processdriver.ErrProtectedUnit, act, unit)
	}
	if isPlatformCoreUnit(unit) && act == "stop" {
		return fmt.Errorf("%w: refusing to stop platform control unit %s (use restart or host CLI instead)", processdriver.ErrProtectedUnit, unit)
	}
	return nil
}

func validateUnitContent(content []byte) error {
	var hasServiceSection, hasExecStart bool
	inService := false
	sc := bufio.NewScanner(bytes.NewReader(content))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			inService = strings.EqualFold(line, "[Service]")
			if inService {
				hasServiceSection = true
			}
			continue
		}
		if inService {
			if idx := strings.IndexByte(line, '='); idx > 0 {
				key := strings.TrimSpace(line[:idx])
				val := strings.TrimSpace(line[idx+1:])
				if strings.EqualFold(key, "ExecStart") && val != "" {
					hasExecStart = true
				}
			}
		}
	}
	if !hasServiceSection || !hasExecStart {
		return fmt.Errorf("%w: systemd unit content must contain [Service] section with non-empty ExecStart", processdriver.ErrInvalidConfigPath)
	}
	return nil
}

func parseUnitNames(raw []byte, prefix string) []string {
	var names []string
	seen := make(map[string]struct{})
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		// Skip ghost / uninstalled / masked units that cannot be controlled.
		if len(fields) >= 2 && (fields[1] == "not-found" || fields[1] == "masked") {
			continue
		}
		unit := fields[0]
		if !strings.HasSuffix(unit, ".service") {
			continue
		}
		if prefix != "" && !strings.HasPrefix(unit, prefix) {
			continue
		}
		if _, ok := seen[unit]; ok {
			continue
		}
		seen[unit] = struct{}{}
		names = append(names, unit)
	}
	return names
}

func parseShowOutput(raw []byte, now time.Time) []processdriver.Process {
	blocks := splitBlankLineBlocks(raw)
	procs := make([]processdriver.Process, 0, len(blocks))
	for _, blk := range blocks {
		props := parseSingleShowBlock(blk)
		id := strings.TrimSpace(props["Id"])
		if id == "" {
			continue
		}
		state := mapSystemdState(props["ActiveState"], props["SubState"])
		pid, _ := strconv.ParseInt(strings.TrimSpace(props["MainPID"]), 10, 32)
		rss := parseMemoryCurrent(props["MemoryCurrent"])
		uptime := parseActiveUptime(props["ActiveEnterTimestamp"], now)
		if state != processdriver.StateRunning && state != processdriver.StateStarting {
			uptime = 0
		}
		group := deriveUnitGroup(id)
		desc := strings.TrimSpace(props["Description"])
		if desc == "" {
			desc = fmt.Sprintf("%s (%s)", props["ActiveState"], props["SubState"])
		}
		procs = append(procs, processdriver.Process{
			Driver:        "systemd",
			Name:          id,
			Group:         group,
			State:         state,
			PID:           int32(pid),
			UptimeSec:     uptime,
			RSSBytes:      rss,
			StdoutLogfile: extractSystemdFileLogPath(props["StandardOutput"]),
			StderrLogfile: extractSystemdFileLogPath(props["StandardError"]),
			Description:   desc,
		})
	}
	return procs
}

func splitBlankLineBlocks(raw []byte) [][]byte {
	var blocks [][]byte
	var cur bytes.Buffer
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := sc.Text()
		if strings.TrimSpace(line) == "" {
			if cur.Len() > 0 {
				blocks = append(blocks, append([]byte(nil), cur.Bytes()...))
				cur.Reset()
			}
			continue
		}
		cur.WriteString(line)
		cur.WriteByte('\n')
	}
	if cur.Len() > 0 {
		blocks = append(blocks, append([]byte(nil), cur.Bytes()...))
	}
	return blocks
}

func parseSingleShowBlock(raw []byte) map[string]string {
	props := make(map[string]string)
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := sc.Text()
		idx := strings.IndexByte(line, '=')
		if idx <= 0 {
			continue
		}
		props[strings.TrimSpace(line[:idx])] = strings.TrimSpace(line[idx+1:])
	}
	return props
}

func mapSystemdState(activeState, subState string) processdriver.State {
	active := strings.ToLower(strings.TrimSpace(activeState))
	sub := strings.ToLower(strings.TrimSpace(subState))
	switch active {
	case "active":
		if sub == "exited" {
			return processdriver.StateExited
		}
		return processdriver.StateRunning
	case "activating", "reloading":
		return processdriver.StateStarting
	case "deactivating":
		return processdriver.StateStopping
	case "failed":
		return processdriver.StateFatal
	case "inactive":
		return processdriver.StateStopped
	default:
		return processdriver.StateUnknown
	}
}

func parseMemoryCurrent(raw string) uint64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "[not set]" || raw == "infinity" {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || v == ^uint64(0) {
		return 0
	}
	return v
}

func parseActiveUptime(raw string, now time.Time) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "n/a" {
		return 0
	}
	candidates := []string{raw}
	// Defense-in-depth: if a localized weekday prefix is still present (e.g. "四 2026-12-03 15:22:27 CST"),
	// strip the first whitespace-delimited token when the remainder starts with a year digit.
	if idx := strings.IndexByte(raw, ' '); idx > 0 {
		rest := strings.TrimSpace(raw[idx+1:])
		if len(rest) >= 4 && rest[0] >= '0' && rest[0] <= '9' {
			candidates = append(candidates, rest)
		}
	}
	layouts := []string{
		"Mon 2006-01-02 15:04:05 MST",
		"Mon 2006-01-02 15:04:05 UTC",
		"2006-01-02 15:04:05 MST",
		"2006-01-02 15:04:05 UTC",
		"2006-01-02 15:04:05",
		time.RFC3339,
	}
	loc := now.Location()
	if loc == nil {
		loc = time.Local
	}
	for _, cand := range candidates {
		for _, layout := range layouts {
			if t, err := time.ParseInLocation(layout, cand, loc); err == nil {
				sec := int64(now.Sub(t).Seconds())
				if sec < 0 {
					return 0
				}
				return sec
			}
		}
	}
	return 0
}

func extractSystemdFileLogPath(raw string) string {
	val := strings.TrimSpace(raw)
	for _, prefix := range []string{"file:", "append:", "truncate:"} {
		if strings.HasPrefix(val, prefix) {
			return strings.TrimSpace(strings.TrimPrefix(val, prefix))
		}
	}
	return ""
}

func deriveUnitGroup(unitName string) string {
	base := strings.TrimSuffix(unitName, ".service")
	if idx := strings.IndexByte(base, '@'); idx > 0 {
		return base[:idx]
	}
	if idx := strings.IndexByte(base, '-'); idx > 0 {
		return base[:idx]
	}
	return "systemd"
}

var _ processdriver.ProcessDriver = (*Driver)(nil)
