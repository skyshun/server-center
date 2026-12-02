package mock_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"server-center/pkg/processdriver"
	"server-center/pkg/processdriver/mock"
)

func TestMockDriverLifecycleAndLogs(t *testing.T) {
	tmp := t.TempDir()
	drv, err := mock.New(mock.Options{
		LogDir:      tmp + "/logs",
		ConfDir:     tmp + "/conf.d",
		LogInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("mock.New failed: %v", err)
	}
	defer drv.Close()

	ctx := context.Background()
	if drv.Name() != "mock" || !drv.Available(ctx) {
		t.Fatalf("unexpected mock driver metadata/availability")
	}

	procs, err := drv.List(ctx)
	if err != nil || len(procs) != 4 {
		t.Fatalf("expected 4 default demo processes, got %d err=%v", len(procs), err)
	}

	// Start a stopped process and wait for simulated log output
	if err := drv.Start(ctx, "payment-notify:payment-notify_00", true); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	logPath, err := drv.ResolveLogPath(ctx, "payment-notify_00", "stdout")
	if err != nil {
		t.Fatalf("ResolveLogPath failed: %v", err)
	}

	time.Sleep(80 * time.Millisecond)
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read simulated log failed: %v", err)
	}
	if !strings.Contains(string(data), "event=started") || !strings.Contains(string(data), "heartbeat job processed") {
		t.Fatalf("expected simulated log output, got:\n%s", string(data))
	}

	// Group stop & restart
	if err := drv.Stop(ctx, "order-worker:*", true); err != nil {
		t.Fatalf("group Stop failed: %v", err)
	}
	procs, _ = drv.List(ctx)
	for _, p := range procs {
		if p.Group == "order-worker" && p.State != processdriver.StateStopped {
			t.Fatalf("expected order-worker stopped, got %+v", p)
		}
	}
	if err := drv.Restart(ctx, "order-worker:*"); err != nil {
		t.Fatalf("group Restart failed: %v", err)
	}
	procs, _ = drv.List(ctx)
	for _, p := range procs {
		if p.Group == "order-worker" && p.State != processdriver.StateRunning {
			t.Fatalf("expected order-worker running after restart, got %+v", p)
		}
	}

	// WriteConfig + autoReload adds new config-managed group
	cfgV1 := "[program:demo-api]\ncommand=/usr/bin/demo-api\nnumprocs=2\nautostart=true\n"
	if err := drv.WriteConfig(ctx, "demo-api.conf", []byte(cfgV1), false); err != nil {
		t.Fatalf("WriteConfig failed: %v", err)
	}
	added, changed, removed, err := drv.Reload(ctx)
	if err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if len(added) != 1 || added[0] != "demo-api" || len(changed) != 0 || len(removed) != 0 {
		t.Fatalf("unexpected reload diff: added=%v changed=%v removed=%v", added, changed, removed)
	}

	// Modify config -> detected as changed
	cfgV2 := "[program:demo-api]\ncommand=/usr/bin/demo-api --v2\nnumprocs=1\nautostart=true\n"
	if err := drv.WriteConfig(ctx, "demo-api.conf", []byte(cfgV2), false); err != nil {
		t.Fatalf("WriteConfig v2 failed: %v", err)
	}
	added, changed, removed, err = drv.Reload(ctx)
	if err != nil || len(added) != 0 || len(changed) != 1 || changed[0] != "demo-api" || len(removed) != 0 {
		t.Fatalf("unexpected reload v2 diff: added=%v changed=%v removed=%v err=%v", added, changed, removed, err)
	}

	// Sandbox path check enforced
	if err := drv.WriteConfig(ctx, "../escape.conf", []byte("x"), false); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
		t.Fatalf("expected ErrInvalidConfigPath, got %v", err)
	}
}
