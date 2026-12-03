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
