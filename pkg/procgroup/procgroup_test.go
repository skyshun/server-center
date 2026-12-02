package procgroup

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// TestHelperSleepProcess acts as a self-contained sleeping child process for timeout tests.
func TestHelperSleepProcess(t *testing.T) {
	if os.Getenv("PROCGROUP_HELPER_SLEEP") != "1" {
		return
	}
	time.Sleep(15 * time.Second)
}

func TestRunSuccess(t *testing.T) {
	res, err := Run(context.Background(), Options{
		Command: "echo hello-procgroup",
		Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if res.ExitCode != 0 {
		t.Fatalf("unexpected exit code: %d, out=%q", res.ExitCode, res.OutputTail)
	}
	if !strings.Contains(res.OutputTail, "hello-procgroup") {
		t.Fatalf("expected output to contain hello-procgroup, got %q", res.OutputTail)
	}
}

func TestTailBufferTruncation(t *testing.T) {
	tb := NewTailBuffer(10)
	_, _ = tb.Write([]byte("0123456789"))
	_, _ = tb.Write([]byte("ABCDE"))
	if !tb.Truncated() {
		t.Fatalf("expected Truncated() == true")
	}
	if got := tb.String(); got != "56789ABCDE" {
		t.Fatalf("unexpected tail: got %q, want %q", got, "56789ABCDE")
	}
}

func TestRunTimeoutKillsProcessTree(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test executable: %v", err)
	}

	start := time.Now()
	res, err := Run(context.Background(), Options{
		Args:        []string{exe, "-test.run=^TestHelperSleepProcess$"},
		Env:         map[string]string{"PROCGROUP_HELPER_SLEEP": "1"},
		Timeout:     350 * time.Millisecond,
		GracePeriod: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Run returned unexpected error: %v", err)
	}
	elapsed := time.Since(start)
	if !res.TimedOut {
		t.Fatalf("expected TimedOut == true, got result=%+v", res)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("process group took too long to terminate: %v", elapsed)
	}
}
