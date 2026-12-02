package logtail_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"server-center/pkg/logtail"
	"server-center/pkg/processdriver/mock"
)

func TestTailerInitialTailLines(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "app.log")

	var sb strings.Builder
	for i := 1; i <= 50; i++ {
		fmt.Fprintf(&sb, "line-%03d\n", i)
	}
	if err := os.WriteFile(logPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write log file: %v", err)
	}

	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		TailLines:     10,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New tailer: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := tailer.Start(ctx); err != nil {
		t.Fatalf("Start tailer: %v", err)
	}
	defer tailer.Close()

	batch, ok := tailer.Next(ctx)
	if !ok {
		t.Fatalf("expected initial tail batch")
	}
	if len(batch.Lines) != 10 {
		t.Fatalf("expected 10 trailing lines, got %d: %v", len(batch.Lines), batch.Lines)
	}
	if batch.Lines[0] != "line-041" || batch.Lines[9] != "line-050" {
		t.Fatalf("unexpected tail range: first=%q last=%q", batch.Lines[0], batch.Lines[9])
	}
}

func TestTailerLineTruncation16KB(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "long.log")

	oversized := strings.Repeat("X", logtail.DefaultMaxLineBytes+5000)
	exact := strings.Repeat("Y", logtail.DefaultMaxLineBytes)
	content := oversized + "\n" + exact + "\r\n"
	if err := os.WriteFile(logPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}

	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		TailLines:     10,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := tailer.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer tailer.Close()

	var lines []string
	for len(lines) < 2 {
		b, ok := tailer.Next(ctx)
		if !ok {
			t.Fatalf("channel closed early, got %d lines", len(lines))
		}
		lines = append(lines, b.Lines...)
	}

	expectedTrunc := strings.Repeat("X", logtail.DefaultMaxLineBytes) + logtail.LineTruncatedSuffix
	if lines[0] != expectedTrunc {
		t.Fatalf("expected truncated 16KB line with suffix, got len=%d suffix=%q", len(lines[0]), lines[0][max(0, len(lines[0])-25):])
	}
	if lines[1] != exact {
		t.Fatalf("expected exact 16KB line with CRLF NOT to be truncated, got len=%d", len(lines[1]))
	}
}

func TestTailerBatchSizeAndIntervalFlush(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "batch.log")
	if err := os.WriteFile(logPath, nil, 0o644); err != nil {
		t.Fatalf("create file: %v", err)
	}

	// Set large FlushInterval so immediate flush must be triggered by BatchMaxBytes (32KB)
	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		FromEnd:       true,
		FlushInterval: 5 * time.Second,
		BatchMaxBytes: 32 * 1024,
		PollInterval:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := tailer.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer tailer.Close()

	// Append 40KB of lines (40 lines x 1024B)
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	line := strings.Repeat("A", 1023) + "\n"
	for i := 0; i < 40; i++ {
		_, _ = f.WriteString(line)
	}
	_ = f.Close()

	start := time.Now()
	b, ok := tailer.Next(ctx)
	if !ok {
		t.Fatalf("expected size-triggered batch")
	}
	if time.Since(start) > 1*time.Second {
		t.Fatalf("size-triggered flush took too long: %v", time.Since(start))
	}
	if len(b.Lines) == 0 {
		t.Fatalf("expected non-empty batch")
	}
}

func TestRingBufferDropOldestAndDroppedCount(t *testing.T) {
	ring := logtail.NewRingBuffer(128)
	// Push 200 batches of 5 lines each -> 72 oldest batches (360 lines) must be dropped.
	for i := 1; i <= 200; i++ {
		lines := make([]string, 5)
		for j := range lines {
			lines[j] = fmt.Sprintf("b%03d-l%d", i, j)
		}
		ring.Push(logtail.Batch{
			Seq:     uint64(i),
			Lines:   lines,
			Rotated: i == 10, // rotated flag on an evicted batch should be preserved!
		})
	}

	if ring.Len() != 128 {
		t.Fatalf("expected ring len 128, got %d", ring.Len())
	}
	if ring.TotalDropped() != 72*5 {
		t.Fatalf("expected total dropped 360, got %d", ring.TotalDropped())
	}

	first, ok := ring.TryPop()
	if !ok {
		t.Fatalf("expected first surviving batch")
	}
	if first.Seq != 73 {
		t.Fatalf("expected oldest surviving seq=73, got %d", first.Seq)
	}
	if first.DroppedLines != 360 {
		t.Fatalf("expected DroppedLines=360 on first popped batch, got %d", first.DroppedLines)
	}
	if !first.Rotated {
		t.Fatalf("expected Rotated=true preserved from evicted batch")
	}

	second, ok := ring.TryPop()
	if !ok || second.Seq != 74 || second.DroppedLines != 0 || second.Rotated {
		t.Fatalf("unexpected second batch: %+v ok=%v", second, ok)
	}
}

func TestTailerLogrotateRenameAndCreate(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "service.log")
	rotatedPath := filepath.Join(dir, "service.log.1")

	if err := os.WriteFile(logPath, []byte("before-1\n"), 0o644); err != nil {
		t.Fatalf("write initial file: %v", err)
	}

	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		TailLines:     10,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tailer.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer tailer.Close()

	b1, ok := tailer.Next(ctx)
	if !ok || len(b1.Lines) != 1 || b1.Lines[0] != "before-1" {
		t.Fatalf("unexpected initial batch: %+v ok=%v", b1, ok)
	}

	// Simulate logrotate rename + create new file with a different inode/file-index.
	if err := os.Rename(logPath, rotatedPath); err != nil {
		t.Fatalf("rename log file: %v", err)
	}
	if err := os.WriteFile(logPath, []byte("after-rotate-1\nafter-rotate-2\n"), 0o644); err != nil {
		t.Fatalf("create rotated replacement file: %v", err)
	}

	var gotRotated bool
	var gotLines []string
	for len(gotLines) < 2 {
		b, ok := tailer.Next(ctx)
		if !ok {
			t.Fatalf("timed out waiting for rotated lines; got=%v rotated=%v", gotLines, gotRotated)
		}
		if b.Rotated {
			gotRotated = true
		}
		gotLines = append(gotLines, b.Lines...)
	}

	if !gotRotated {
		t.Fatalf("expected Rotated=true after rename+create logrotate")
	}
	if gotLines[0] != "after-rotate-1" || gotLines[1] != "after-rotate-2" {
		t.Fatalf("unexpected post-rotation lines: %v", gotLines)
	}
}

func TestTailerLogrotateCopyTruncate(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "copytrunc.log")

	if err := os.WriteFile(logPath, []byte("old-line-1-very-long-payload\nold-line-2-very-long-payload\n"), 0o644); err != nil {
		t.Fatalf("write initial file: %v", err)
	}

	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		TailLines:     10,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tailer.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer tailer.Close()

	b1, ok := tailer.Next(ctx)
	if !ok || len(b1.Lines) != 2 {
		t.Fatalf("expected 2 initial lines, got %+v ok=%v", b1, ok)
	}

	// Simulate copytruncate: truncate to 0 and write a smaller new line.
	if err := os.Truncate(logPath, 0); err != nil {
		t.Fatalf("truncate file: %v", err)
	}
	f, err := os.OpenFile(logPath, os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open truncated file: %v", err)
	}
	_, _ = f.WriteString("fresh-1\n")
	_ = f.Close()

	var gotRotated bool
	var gotLines []string
	for len(gotLines) < 1 {
		b, ok := tailer.Next(ctx)
		if !ok {
			t.Fatalf("timed out waiting for post-truncate line; rotated=%v", gotRotated)
		}
		if b.Rotated {
			gotRotated = true
		}
		gotLines = append(gotLines, b.Lines...)
	}

	if !gotRotated {
		t.Fatalf("expected Rotated=true after copytruncate")
	}
	if gotLines[0] != "fresh-1" {
		t.Fatalf("expected fresh-1 after truncate, got %q", gotLines[0])
	}
}

func TestTailerIdleTTLReclaim(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "idle.log")
	if err := os.WriteFile(logPath, []byte("hello\n"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}

	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		TailLines:     5,
		FlushInterval: 15 * time.Millisecond,
		PollInterval:  15 * time.Millisecond,
		IdleTTL:       80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tailer.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer tailer.Close()

	var sawEOF bool
	for {
		b, ok := tailer.Next(ctx)
		if !ok {
			break
		}
		if b.EOF {
			sawEOF = true
		}
	}
	if !sawEOF {
		t.Fatalf("expected tailer to emit EOF batch when IdleTTL expired")
	}
}

func TestTailerWithMockDriverLiveStream(t *testing.T) {
	tmp := t.TempDir()
	drv, err := mock.New(mock.Options{
		LogDir:      filepath.Join(tmp, "logs"),
		ConfDir:     filepath.Join(tmp, "conf"),
		LogInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("mock.New: %v", err)
	}
	defer drv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	logPath, err := drv.ResolveLogPath(ctx, "order-worker:order-worker_00", "stdout")
	if err != nil {
		t.Fatalf("ResolveLogPath: %v", err)
	}

	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		TailLines:     20,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("logtail.New: %v", err)
	}
	if err := tailer.Start(ctx); err != nil {
		t.Fatalf("tailer.Start: %v", err)
	}
	defer tailer.Close()

	var collected []string
	for len(collected) < 3 {
		b, ok := tailer.Next(ctx)
		if !ok {
			t.Fatalf("stream ended early, collected=%v", collected)
		}
		collected = append(collected, b.Lines...)
	}
	joined := strings.Join(collected, "\n")
	if !strings.Contains(joined, "order-worker:order-worker_00") {
		t.Fatalf("expected mock process log lines, got:\n%s", joined)
	}
}
