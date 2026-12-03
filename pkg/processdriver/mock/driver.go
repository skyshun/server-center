package mock

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"server-center/pkg/processdriver"
)

const DriverName = "mock"

// ProcessSpec defines an initial simulated process for MockDriver.
type ProcessSpec struct {
	Name          string
	Group         string
	AutoStart     bool
	StdoutLogfile string
	StderrLogfile string
	Description   string
}

// Options configures MockDriver.
type Options struct {
	// LogDir stores simulated stdout/stderr log files (default: <os.TempDir()>/server-center-mock-logs).
	LogDir string
	// ConfDir is the sandboxed directory for WriteConfig and Reload (default: <os.TempDir()>/server-center-mock-conf).
	ConfDir string
	// LogInterval controls how often running mock processes emit simulated log lines.
	// Zero defaults to 1s; negative disables automatic background log generation.
	LogInterval time.Duration
	// InitialProcesses seeds the initial process table. If empty and DisableDefaultSeed is false,
	// a realistic set of demo processes is created.
	InitialProcesses []ProcessSpec
	// DisableDefaultSeed prevents seeding default demo processes when InitialProcesses is empty.
	DisableDefaultSeed bool
}

type procEntry struct {
	info        processdriver.Process
	startedAt   time.Time
	fromConfig  bool
	configHash  string
	stopEmitter context.CancelFunc
	seq         atomic.Uint64
}

// MockDriver is an in-memory ProcessDriver with real local log file emission for
// Windows local development, live demos, and integration tests.
type MockDriver struct {
	mu          sync.RWMutex
	logDir      string
	confDir     string
	logInterval time.Duration
	nextPID     atomic.Int32
	procs       map[string]*procEntry // key: FullName ("group:name")
	closed      bool
	wg          sync.WaitGroup
}

// New creates a new MockDriver and initializes its log/config directories and initial processes.
func New(opts Options) (*MockDriver, error) {
	logDir := strings.TrimSpace(opts.LogDir)
	if logDir == "" {
		logDir = filepath.Join(os.TempDir(), "server-center-mock-logs")
	}
	confDir := strings.TrimSpace(opts.ConfDir)
	if confDir == "" {
		confDir = filepath.Join(os.TempDir(), "server-center-mock-conf")
	}
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return nil, fmt.Errorf("mock driver create log dir: %w", err)
	}
	if err := os.MkdirAll(confDir, 0o755); err != nil {
		return nil, fmt.Errorf("mock driver create conf dir: %w", err)
	}

	logInterval := opts.LogInterval
	if logInterval == 0 {
		logInterval = time.Second
	}

	d := &MockDriver{
		logDir:      logDir,
		confDir:     confDir,
		logInterval: logInterval,
		procs:       make(map[string]*procEntry),
	}
	d.nextPID.Store(10000)

	specs := opts.InitialProcesses
	if len(specs) == 0 && !opts.DisableDefaultSeed {
		specs = defaultDemoSpecs()
	}

	d.mu.Lock()
	for _, spec := range specs {
		entry := d.newEntryLocked(spec, false, "")
		d.procs[entry.info.FullName()] = entry
		if spec.AutoStart {
			d.startEntryLocked(entry)
		}
	}
	d.mu.Unlock()

	return d, nil
}

func defaultDemoSpecs() []ProcessSpec {
	return []ProcessSpec{
		{Name: "order-worker_00", Group: "order-worker", AutoStart: true, Description: "mock order consumer #0"},
		{Name: "order-worker_01", Group: "order-worker", AutoStart: true, Description: "mock order consumer #1"},
		{Name: "payment-notify_00", Group: "payment-notify", AutoStart: false, Description: "mock payment webhook notifier"},
		{Name: "report-export_00", Group: "report-export", AutoStart: true, Description: "mock async report exporter"},
	}
}

// Close stops all background simulated log emitters and waits for them to exit.
func (d *MockDriver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	for _, entry := range d.procs {
		if entry.stopEmitter != nil {
			entry.stopEmitter()
			entry.stopEmitter = nil
		}
	}
	d.mu.Unlock()
	d.wg.Wait()
	return nil
}

// Name returns "mock".
func (d *MockDriver) Name() string {
	return DriverName
}

// Available always returns true unless the driver has been closed.
func (d *MockDriver) Available(_ context.Context) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return !d.closed
}

// List returns a sorted snapshot of all mock processes.
func (d *MockDriver) List(_ context.Context) ([]processdriver.Process, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	now := time.Now()
	out := make([]processdriver.Process, 0, len(d.procs))
	for _, entry := range d.procs {
		p := entry.info
		if p.State == processdriver.StateRunning && !entry.startedAt.IsZero() {
			p.UptimeSec = int64(now.Sub(entry.startedAt).Seconds())
			p.CPUPercent = 1.2
			p.RSSBytes = 24 * 1024 * 1024
		} else {
			p.UptimeSec = 0
			p.CPUPercent = 0
			p.RSSBytes = 0
		}
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].FullName() < out[j].FullName()
	})
	return out, nil
}

// Start transitions one process or an entire "group:*" to RUNNING and starts simulated log output.
func (d *MockDriver) Start(_ context.Context, name string, _ bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	targets, err := d.matchTargetsLocked(name)
	if err != nil {
		return err
	}
	for _, entry := range targets {
		d.startEntryLocked(entry)
	}
	return nil
}

// Stop transitions one process or an entire "group:*" to STOPPED and halts simulated log output.
func (d *MockDriver) Stop(_ context.Context, name string, _ bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	targets, err := d.matchTargetsLocked(name)
	if err != nil {
		return err
	}
	for _, entry := range targets {
		d.stopEntryLocked(entry)
	}
	return nil
}

// Restart stops and immediately restarts the matched process(es) with a fresh PID.
func (d *MockDriver) Restart(_ context.Context, name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	targets, err := d.matchTargetsLocked(name)
	if err != nil {
		return err
	}
	for _, entry := range targets {
		d.stopEntryLocked(entry)
		d.startEntryLocked(entry)
	}
	return nil
}

// WriteConfig validates fileName inside ConfDir and atomically writes the config file.
func (d *MockDriver) WriteConfig(ctx context.Context, fileName string, content []byte, autoReload bool) error {
	if _, err := processdriver.WriteConfigAtomic(d.confDir, fileName, content); err != nil {
		return err
	}
	if autoReload {
		if _, _, _, err := d.Reload(ctx); err != nil {
			return err
		}
	}
	return nil
}

// DeleteConfig safely removes a managed config file inside ConfDir and reloads to stop/remove dropped programs.
func (d *MockDriver) DeleteConfig(ctx context.Context, fileName string, autoReload bool) error {
	if _, err := processdriver.DeleteConfigAtomic(d.confDir, fileName); err != nil {
		return err
	}
	if autoReload {
		if _, _, _, err := d.Reload(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Reload scans ConfDir for .conf/.ini files containing [program:xxx] sections and applies diffs.
func (d *MockDriver) Reload(_ context.Context) (added, changed, removed []string, err error) {
	parsed, err := d.parseConfDir()
	if err != nil {
		return nil, nil, nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	// Group existing config-managed entries by group name.
	existingGroups := make(map[string]string) // group -> configHash
	for _, entry := range d.procs {
		if entry.fromConfig {
			existingGroups[entry.info.Group] = entry.configHash
		}
	}

	// Determine removed groups.
	for group := range existingGroups {
		if _, exists := parsed[group]; !exists {
			removed = append(removed, group)
			for key, entry := range d.procs {
				if entry.fromConfig && entry.info.Group == group {
					d.stopEntryLocked(entry)
					delete(d.procs, key)
				}
			}
		}
	}

	// Determine added / changed groups.
	for group, prog := range parsed {
		oldHash, existed := existingGroups[group]
		if !existed {
			added = append(added, group)
			d.applyParsedProgramLocked(prog)
		} else if oldHash != prog.hash {
			changed = append(changed, group)
			for key, entry := range d.procs {
				if entry.fromConfig && entry.info.Group == group {
					d.stopEntryLocked(entry)
					delete(d.procs, key)
				}
			}
			d.applyParsedProgramLocked(prog)
		}
	}

	sort.Strings(added)
	sort.Strings(changed)
	sort.Strings(removed)
	return added, changed, removed, nil
}

// ResolveLogPath returns the real local stdout or stderr log file path for name.
func (d *MockDriver) ResolveLogPath(_ context.Context, name string, stream string) (string, error) {
	normStream, err := processdriver.NormalizeStream(stream)
	if err != nil {
		return "", err
	}

	d.mu.RLock()
	targets, err := d.matchTargetsLocked(name)
	if err != nil {
		d.mu.RUnlock()
		return "", err
	}
	entry := targets[0]
	logPath := entry.info.StdoutLogfile
	if normStream == "stderr" {
		logPath = entry.info.StderrLogfile
	}
	d.mu.RUnlock()

	if strings.TrimSpace(logPath) == "" {
		return "", fmt.Errorf("%w: %s (%s)", processdriver.ErrLogNotConfigured, name, normStream)
	}
	if err := ensureFileExists(logPath); err != nil {
		return "", fmt.Errorf("mock driver prepare log file: %w", err)
	}
	return logPath, nil
}

// WriteLogLine appends a custom line to the given process's stdout or stderr log file (useful for tests/demos).
func (d *MockDriver) WriteLogLine(name, stream, line string) error {
	logPath, err := d.ResolveLogPath(context.Background(), name, stream)
	if err != nil {
		return err
	}
	return appendLine(logPath, line)
}

func (d *MockDriver) newEntryLocked(spec ProcessSpec, fromConfig bool, configHash string) *procEntry {
	name := strings.TrimSpace(spec.Name)
	group := strings.TrimSpace(spec.Group)
	if group == "" {
		group = name
	}
	safeFileBase := sanitizeFilename(group + "_" + name)
	stdoutPath := spec.StdoutLogfile
	if stdoutPath == "" {
		stdoutPath = filepath.Join(d.logDir, safeFileBase+".stdout.log")
	}
	stderrPath := spec.StderrLogfile
	if stderrPath == "" {
		stderrPath = filepath.Join(d.logDir, safeFileBase+".stderr.log")
	}
	desc := spec.Description
	if desc == "" {
		desc = "mock managed process"
	}
	return &procEntry{
		info: processdriver.Process{
			Driver:        DriverName,
			Name:          name,
			Group:         group,
			State:         processdriver.StateStopped,
			StdoutLogfile: stdoutPath,
			StderrLogfile: stderrPath,
			Description:   desc,
		},
		fromConfig: fromConfig,
		configHash: configHash,
	}
}

func (d *MockDriver) startEntryLocked(entry *procEntry) {
	if entry.info.State == processdriver.StateRunning {
		return
	}
	entry.info.State = processdriver.StateRunning
	entry.info.PID = d.nextPID.Add(1)
	entry.startedAt = time.Now()
	entry.info.Description = fmt.Sprintf("pid %d, started at %s", entry.info.PID, entry.startedAt.Format(time.RFC3339))

	_ = ensureFileExists(entry.info.StdoutLogfile)
	_ = ensureFileExists(entry.info.StderrLogfile)
	_ = appendLine(entry.info.StdoutLogfile, fmt.Sprintf("[%s] INFO process=%s pid=%d event=started", time.Now().Format(time.RFC3339), entry.info.FullName(), entry.info.PID))

	if d.closed || d.logInterval <= 0 {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	entry.stopEmitter = cancel
	fullName := entry.info.FullName()
	pid := entry.info.PID
	stdoutPath := entry.info.StdoutLogfile
	stderrPath := entry.info.StderrLogfile
	interval := d.logInterval

	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case ts := <-ticker.C:
				n := entry.seq.Add(1)
				line := fmt.Sprintf("[%s] INFO process=%s pid=%d seq=%d msg=\"heartbeat job processed\"", ts.Format(time.RFC3339Nano), fullName, pid, n)
				_ = appendLine(stdoutPath, line)
				if n%5 == 0 {
					errLine := fmt.Sprintf("[%s] WARN process=%s pid=%d seq=%d msg=\"simulated slow query 120ms\"", ts.Format(time.RFC3339Nano), fullName, pid, n)
					_ = appendLine(stderrPath, errLine)
				}
			}
		}
	}()
}

func (d *MockDriver) stopEntryLocked(entry *procEntry) {
	if entry.stopEmitter != nil {
		entry.stopEmitter()
		entry.stopEmitter = nil
	}
	if entry.info.State == processdriver.StateRunning {
		_ = appendLine(entry.info.StdoutLogfile, fmt.Sprintf("[%s] INFO process=%s pid=%d event=stopped", time.Now().Format(time.RFC3339), entry.info.FullName(), entry.info.PID))
	}
	entry.info.State = processdriver.StateStopped
	entry.info.PID = 0
	entry.startedAt = time.Time{}
	entry.info.Description = "Not started"
}

func (d *MockDriver) matchTargetsLocked(name string) ([]*procEntry, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, processdriver.ErrInvalidName
	}
	if strings.HasSuffix(name, ":*") {
		group := strings.TrimSuffix(name, ":*")
		var matched []*procEntry
		for _, entry := range d.procs {
			if entry.info.Group == group {
				matched = append(matched, entry)
			}
		}
		if len(matched) == 0 {
			return nil, fmt.Errorf("%w: %s", processdriver.ErrNotFound, name)
		}
		sort.Slice(matched, func(i, j int) bool {
			return matched[i].info.FullName() < matched[j].info.FullName()
		})
		return matched, nil
	}

	if entry, ok := d.procs[name]; ok {
		return []*procEntry{entry}, nil
	}
	for _, entry := range d.procs {
		if entry.info.Name == name || entry.info.FullName() == name {
			return []*procEntry{entry}, nil
		}
	}
	return nil, fmt.Errorf("%w: %s", processdriver.ErrNotFound, name)
}

type parsedProgram struct {
	group         string
	numProcs      int
	autoStart     bool
	stdoutLogfile string
	stderrLogfile string
	command       string
	hash          string
}

func (d *MockDriver) applyParsedProgramLocked(prog parsedProgram) {
	count := prog.numProcs
	if count <= 0 {
		count = 1
	}
	for i := 0; i < count; i++ {
		procName := prog.group
		if count > 1 {
			procName = fmt.Sprintf("%s_%02d", prog.group, i)
		}
		spec := ProcessSpec{
			Name:          procName,
			Group:         prog.group,
			AutoStart:     prog.autoStart,
			StdoutLogfile: prog.stdoutLogfile,
			StderrLogfile: prog.stderrLogfile,
			Description:   prog.command,
		}
		entry := d.newEntryLocked(spec, true, prog.hash)
		d.procs[entry.info.FullName()] = entry
		if prog.autoStart {
			d.startEntryLocked(entry)
		}
	}
}

func (d *MockDriver) parseConfDir() (map[string]parsedProgram, error) {
	entries, err := os.ReadDir(d.confDir)
	if err != nil {
		return nil, fmt.Errorf("read mock conf dir: %w", err)
	}

	result := make(map[string]parsedProgram)
	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(de.Name()))
		if ext != ".conf" && ext != ".ini" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(d.confDir, de.Name()))
		if err != nil {
			return nil, fmt.Errorf("read mock config %s: %w", de.Name(), err)
		}
		parseINIPrograms(data, result)
	}
	return result, nil
}

func parseINIPrograms(data []byte, out map[string]parsedProgram) {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	var currentGroup string
	var currentKV []string
	var cur parsedProgram

	flush := func() {
		if currentGroup == "" {
			return
		}
		sort.Strings(currentKV)
		sum := sha256.Sum256([]byte(currentGroup + "\n" + strings.Join(currentKV, "\n")))
		cur.hash = hex.EncodeToString(sum[:])
		out[currentGroup] = cur
	}

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, ";") || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			flush()
			currentGroup = ""
			currentKV = nil
			section := strings.TrimSpace(line[1 : len(line)-1])
			if strings.HasPrefix(section, "program:") {
				name := strings.TrimSpace(strings.TrimPrefix(section, "program:"))
				if name != "" {
					currentGroup = name
					cur = parsedProgram{
						group:     name,
						numProcs:  1,
						autoStart: true,
					}
				}
			}
			continue
		}
		if currentGroup == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(k))
		val := strings.TrimSpace(v)
		currentKV = append(currentKV, key+"="+val)

		switch key {
		case "numprocs":
			if n, err := strconv.Atoi(val); err == nil && n > 0 {
				cur.numProcs = n
			}
		case "autostart":
			cur.autoStart = strings.EqualFold(val, "true") || val == "1"
		case "stdout_logfile":
			cur.stdoutLogfile = val
		case "stderr_logfile":
			cur.stderrLogfile = val
		case "command":
			cur.command = val
		}
	}
	flush()
}

func ensureFileExists(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	return f.Close()
}

func appendLine(path, line string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if !strings.HasSuffix(line, "\n") {
		line += "\n"
	}
	_, err = f.WriteString(line)
	return err
}

func sanitizeFilename(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "process"
	}
	return b.String()
}
