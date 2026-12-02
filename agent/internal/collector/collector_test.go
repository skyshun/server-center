package collector

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func TestCollectorHostInfoAndMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	c := New("", "test-node-01")
	hi := c.HostInfo(ctx, []string{"mock"})
	if hi.Hostname != "test-node-01" {
		t.Fatalf("expected hostname override, got %q", hi.Hostname)
	}
	if hi.Os != runtime.GOOS || hi.Arch != runtime.GOARCH || hi.CpuCores <= 0 {
		t.Fatalf("unexpected HostInfo: %+v", hi)
	}
	if hi.MemTotalBytes == 0 {
		t.Fatalf("expected non-zero MemTotalBytes")
	}

	m1, err := c.CollectMetrics(ctx, "node-1", nil)
	if err != nil {
		t.Fatalf("CollectMetrics #1 failed: %v", err)
	}
	if m1.NodeId != "node-1" || m1.CollectedAtMs == 0 || m1.MemUsedBytes == 0 {
		t.Fatalf("unexpected MetricsReport #1: %+v", m1)
	}

	time.Sleep(80 * time.Millisecond)
	m2, err := c.CollectMetrics(ctx, "node-1", nil)
	if err != nil {
		t.Fatalf("CollectMetrics #2 failed: %v", err)
	}
	if m2.CollectedAtMs < m1.CollectedAtMs {
		t.Fatalf("timestamps should be monotonic")
	}

	rss := c.AgentRSSBytes(ctx)
	if rss == 0 {
		t.Fatalf("expected positive AgentRSSBytes")
	}
}
