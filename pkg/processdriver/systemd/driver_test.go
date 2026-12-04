package systemd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"server-center/pkg/processdriver"
)

type fakeRunner struct {
	mu      sync.Mutex
	calls   [][]string
	outputs map[string][]byte
	errs    map[string]error
}

func (f *fakeRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	line := append([]string{name}, args...)
	f.calls = append(f.calls, line)
	key := strings.Join(args, " ")
	for pattern, err := range f.errs {
		if strings.HasPrefix(key, pattern) {
			return nil, err
		}
	}
	for pattern, out := range f.outputs {
		if strings.HasPrefix(key, pattern) {
			return out, nil
		}
	}
	return nil, nil
}

func TestSystemdDriverListControlReloadWriteConfigAndLogs(t *testing.T) {
	ctx := context.Background()
	unitDir := t.TempDir()
	startTime := time.Now().Add(-90 * time.Second).UTC().Format("Mon 2006-01-02 15:04:05 UTC")

	runner := &fakeRunner{
		outputs: map[string][]byte{
			"--version": []byte("systemd 255 (255.4-1ubuntu8)\n"),
			"list-units": []byte(
				"app-api.service loaded active running App API Server\n" +
					"app-worker.service loaded failed failed App Queue Worker\n" +
					"app-cron.service loaded inactive dead App Cron Helper\n",
			),
			"show --no-pager --property=Id,ActiveState": []byte(
				"Id=app-api.service\n" +
					"ActiveState=active\n" +
					"SubState=running\n" +
					"MainPID=4321\n" +
					"ActiveEnterTimestamp=" + startTime + "\n" +
					"MemoryCurrent=67108864\n" +
					"StandardOutput=append:/var/log/app-api.out.log\n" +
					"StandardError=file:/var/log/app-api.err.log\n" +
					"Description=App API Server\n\n" +
					"Id=app-worker.service\n" +
					"ActiveState=failed\n" +
					"SubState=failed\n" +
					"MainPID=0\n" +
					"MemoryCurrent=[not set]\n" +
					"StandardOutput=journal\n" +
					"StandardError=journal\n" +
					"Description=App Queue Worker\n\n" +
					"Id=app-cron.service\n" +
					"ActiveState=inactive\n" +
					"SubState=dead\n" +
					"MainPID=0\n" +
					"Description=App Cron Helper\n",
			),
			"show --no-pager --property=StandardOutput,StandardError app-api.service": []byte(
				"StandardOutput=append:/var/log/app-api.out.log\n" +
					"StandardError=file:/var/log/app-api.err.log\n",
			),
			"show --no-pager --property=StandardOutput,StandardError app-worker.service": []byte(
				"StandardOutput=journal\nStandardError=journal\n",
			),
		},
	}

	drv := New(Config{
		UnitDir:    unitDir,
		UnitPrefix: "app-",
		Runner:     runner,
	})

	if !drv.Available(ctx) {
		t.Fatalf("expected Available=true with fakeRunner")
	}

	// 1. List and verify state mapping, PID, RSS, uptime, log paths.
	procs, err := drv.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(procs) != 3 {
		t.Fatalf("expected 3 units, got %d", len(procs))
	}
	byName := map[string]processdriver.Process{}
	for _, p := range procs {
		byName[p.Name] = p
	}
	api := byName["app-api.service"]
	if api.State != processdriver.StateRunning || api.PID != 4321 || api.RSSBytes != 67108864 || api.UptimeSec < 80 {
		t.Fatalf("unexpected api process: %+v", api)
	}
	if api.StdoutLogfile != "/var/log/app-api.out.log" || api.StderrLogfile != "/var/log/app-api.err.log" {
		t.Fatalf("unexpected api logs: stdout=%q stderr=%q", api.StdoutLogfile, api.StderrLogfile)
	}
	if byName["app-worker.service"].State != processdriver.StateFatal {
		t.Fatalf("expected worker FATAL, got %s", byName["app-worker.service"].State)
	}
	if byName["app-cron.service"].State != processdriver.StateStopped {
		t.Fatalf("expected cron STOPPED, got %s", byName["app-cron.service"].State)
	}

	// 2. Start / Stop / Restart (including wildcard group "app:*").
	if err := drv.Start(ctx, "app-api", false); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := drv.Stop(ctx, "app-api.service", true); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if err := drv.Restart(ctx, "app:*"); err != nil {
		t.Fatalf("Restart group failed: %v", err)
	}

	// 3. WriteConfig sandbox check + atomic write + daemon-reload tracking.
	if err := drv.WriteConfig(ctx, "../escape.service", []byte("[Unit]"), false); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
		t.Fatalf("expected ErrInvalidConfigPath for traversal, got %v", err)
	}
	unitBody := []byte("[Unit]\nDescription=Managed Billing\n[Service]\nExecStart=/usr/local/bin/billing\n")
	if err := drv.WriteConfig(ctx, "app-billing", unitBody, false); err != nil {
		t.Fatalf("WriteConfig failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(unitDir, "app-billing.service")); err != nil {
		t.Fatalf("written unit file missing: %v", err)
	}
	added, changed, removed, err := drv.Reload(ctx)
	if err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if len(added) != 1 || added[0] != "app-billing.service" || len(changed) != 0 || len(removed) != 0 {
		t.Fatalf("unexpected reload diff: added=%v changed=%v removed=%v", added, changed, removed)
	}

	// 3b. DeleteConfig stops/disables unit, deletes unit file, and runs daemon-reload.
	if err := drv.DeleteConfig(ctx, "app-billing", true); err != nil {
		t.Fatalf("DeleteConfig failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(unitDir, "app-billing.service")); !os.IsNotExist(err) {
		t.Fatalf("expected app-billing.service removed from disk")
	}
	if err := drv.DeleteConfig(ctx, "../escape.service", true); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
		t.Fatalf("expected ErrInvalidConfigPath for delete traversal, got %v", err)
	}

	// 4. ResolveLogPath for file-backed unit vs journal-only unit.
	outPath, err := drv.ResolveLogPath(ctx, "app-api", "stdout")
	if err != nil || outPath != "/var/log/app-api.out.log" {
		t.Fatalf("ResolveLogPath stdout mismatch: path=%q err=%v", outPath, err)
	}
	errPath, err := drv.ResolveLogPath(ctx, "app-api", "stderr")
	if err != nil || errPath != "/var/log/app-api.err.log" {
		t.Fatalf("ResolveLogPath stderr mismatch: path=%q err=%v", errPath, err)
	}
	if _, err := drv.ResolveLogPath(ctx, "app-worker", "stdout"); !errors.Is(err, processdriver.ErrLogNotConfigured) {
		t.Fatalf("expected ErrLogNotConfigured for journal-only unit, got %v", err)
	}
}

func TestSystemdDriverCompatibilityAndProductionSafetyGuards(t *testing.T) {
	ctx := context.Background()
	unitDir := t.TempDir()

	runner := &fakeRunner{
		outputs: map[string][]byte{
			"list-units": []byte(
				"server-center.service loaded active running Server Center\n" +
					"server-agent.service loaded active running Server Agent\n" +
					"sshd.service loaded active running OpenSSH server daemon\n" +
					"systemd-journald.service loaded active running Journal Service\n" +
					"syslog.service not-found inactive dead syslog.service\n" +
					"legacy.service masked inactive dead legacy.service\n" +
					"app-worker.service loaded active running App Worker\n",
			),
			"show --no-pager --property=Id,ActiveState": []byte(
				"Id=server-center.service\nActiveState=active\nSubState=running\nMainPID=101\n\n" +
					"Id=server-agent.service\nActiveState=active\nSubState=running\nMainPID=102\n\n" +
					"Id=sshd.service\nActiveState=active\nSubState=running\nMainPID=103\n\n" +
					"Id=systemd-journald.service\nActiveState=active\nSubState=running\nMainPID=104\n\n" +
					"Id=app-worker.service\nActiveState=active\nSubState=running\nMainPID=105\n",
			),
		},
	}

	drv := New(Config{
		UnitDir: unitDir,
		Runner:  runner,
	})

	// 1. List must filter out not-found / masked ghost units.
	procs, err := drv.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	for _, p := range procs {
		if p.Name == "syslog.service" || p.Name == "legacy.service" {
			t.Fatalf("ghost unit %s should have been filtered out", p.Name)
		}
		if p.FullName() != p.Name {
			t.Fatalf("systemd FullName() must not prepend group prefix: got %q want %q", p.FullName(), p.Name)
		}
	}

	// 2. Legacy Supervisor-style "group:unit.service" prefix must be stripped transparently.
	if err := drv.Restart(ctx, "server:server-center.service"); err != nil {
		t.Fatalf("Restart with legacy group prefix failed: %v", err)
	}
	lastCall := strings.Join(runner.calls[len(runner.calls)-1], " ")
	if lastCall != "systemctl restart server-center.service" {
		t.Fatalf("expected stripped unit name in systemctl call, got %q", lastCall)
	}

	// 3. Restarting server-agent.service must use --no-block to avoid self-termination deadlock.
	if err := drv.Restart(ctx, "server:server-agent.service"); err != nil {
		t.Fatalf("Restart server-agent failed: %v", err)
	}
	lastCall = strings.Join(runner.calls[len(runner.calls)-1], " ")
	if lastCall != "systemctl restart --no-block server-agent.service" {
		t.Fatalf("expected non-blocking self-restart for server-agent, got %q", lastCall)
	}

	// 4. Protected OS units and platform core units must block destructive stop/config operations.
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"stop sshd", func() error { return drv.Stop(ctx, "sshd.service", true) }},
		{"restart sshd", func() error { return drv.Restart(ctx, "sshd.service") }},
		{"stop systemd-journald", func() error { return drv.Stop(ctx, "systemd-journald.service", true) }},
		{"stop server-agent", func() error { return drv.Stop(ctx, "server-agent.service", true) }},
		{"stop server-center", func() error { return drv.Stop(ctx, "server-center.service", true) }},
		{"write sshd unit", func() error {
			return drv.WriteConfig(ctx, "sshd.service", []byte("[Service]\nExecStart=/bin/true\n"), false)
		}},
		{"delete server-center unit", func() error { return drv.DeleteConfig(ctx, "server-center.service", false) }},
	} {
		if err := tc.fn(); !errors.Is(err, processdriver.ErrProtectedUnit) {
			t.Fatalf("%s: expected ErrProtectedUnit, got %v", tc.name, err)
		}
	}

	// 5. Wildcard group "server:*" must exclude protected platform units (server-center / server-agent).
	if err := drv.Stop(ctx, "server:*", true); !errors.Is(err, processdriver.ErrNotFound) {
		t.Fatalf("expected ErrNotFound when all wildcard matches are protected units, got %v", err)
	}

	// 6. WriteConfig must reject malformed unit files lacking [Service] + ExecStart.
	if err := drv.WriteConfig(ctx, "app-bad.service", []byte("[Unit]\nDescription=Broken\n"), false); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
		t.Fatalf("expected ErrInvalidConfigPath for invalid unit content, got %v", err)
	}
}

func TestParseActiveUptimeAcrossLocalesAndTimezones(t *testing.T) {
	cst := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 3, 15, 52, 27, 0, cst)

	cases := []struct {
		name    string
		raw     string
		wantSec int64
	}{
		{"english CST", "Thu 2026-12-03 15:22:27 CST", 1800},
		{"chinese weekday CST", "四 2026-12-03 15:22:27 CST", 1800},
		{"japanese weekday CST", "木 2026-12-03 15:22:27 CST", 1800},
		{"utc timestamp", "Thu 2026-12-03 07:22:27 UTC", 1800},
		{"no weekday", "2026-12-03 15:22:27 CST", 1800},
		{"empty", "", 0},
		{"n/a", "n/a", 0},
	}
	for _, tc := range cases {
		if got := parseActiveUptime(tc.raw, now); got != tc.wantSec {
			t.Fatalf("%s: parseActiveUptime(%q) = %d, want %d", tc.name, tc.raw, got, tc.wantSec)
		}
	}
}
