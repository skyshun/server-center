package procgroup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"time"
)

const (
	// DefaultMaxOutputBytes caps captured stdout+stderr tail to 64KB.
	DefaultMaxOutputBytes = 64 * 1024
	// DefaultGracePeriod is the wait time between graceful termination and hard kill.
	DefaultGracePeriod = 3 * time.Second
)

// Options defines execution and isolation parameters for a subprocess group.
type Options struct {
	// Command is executed via platform shell ("sh -c" on Unix, "cmd /C" on Windows) when Args is empty.
	Command string
	// Args executes Args[0] directly with Args[1:] without invoking a shell when non-empty.
	Args []string
	// WorkDir sets the process working directory (optional).
	WorkDir string
	// RunAsUser specifies the OS user account to run the subprocess as on Unix (optional; ignored on Windows).
	RunAsUser string
	// Env injects extra environment key-value pairs on top of the inherited environment.
	Env map[string]string
	// Timeout enforces a hard execution deadline; <= 0 means no timeout beyond ctx.
	Timeout time.Duration
	// GracePeriod sets how long to wait after graceful signal before SIGKILL/-pgid force kill.
	GracePeriod time.Duration
	// MaxOutputBytes caps the captured combined output tail (default 64KB).
	MaxOutputBytes int
}

// Result contains the outcome of a completed or terminated subprocess group.
type Result struct {
	PID        int           `json:"pid"`
	ExitCode   int           `json:"exit_code"`
	OutputTail string        `json:"output_tail"`
	TimedOut   bool          `json:"timed_out"`
	Killed     bool          `json:"killed"`
	Truncated  bool          `json:"truncated"`
	Duration   time.Duration `json:"duration"`
}

// TailBuffer is a thread-safe bounded buffer that preserves the most recent max bytes written.
type TailBuffer struct {
	mu        sync.Mutex
	max       int
	buf       []byte
	truncated bool
}

// NewTailBuffer creates a TailBuffer retaining up to max bytes.
func NewTailBuffer(max int) *TailBuffer {
	if max <= 0 {
		max = DefaultMaxOutputBytes
	}
	return &TailBuffer{max: max}
}

// Write appends p and discards oldest bytes if total exceeds max.
func (t *TailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	origLen := len(p)
	if len(p) >= t.max {
		t.buf = append(t.buf[:0], p[len(p)-t.max:]...)
		t.truncated = true
		return origLen, nil
	}

	if len(t.buf)+len(p) > t.max {
		overflow := len(t.buf) + len(p) - t.max
		copy(t.buf, t.buf[overflow:])
		t.buf = t.buf[:len(t.buf)-overflow]
		t.truncated = true
	}
	t.buf = append(t.buf, p...)
	return origLen, nil
}

// String returns the retained tail bytes as a string.
func (t *TailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(bytes.Clone(t.buf))
}

// Truncated reports whether older bytes were discarded.
func (t *TailBuffer) Truncated() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.truncated
}

// Run executes a command inside its own process group and guarantees entire process-tree cleanup on timeout/cancel.
func Run(ctx context.Context, opts Options) (*Result, error) {
	if opts.Command == "" && len(opts.Args) == 0 {
		return nil, errors.New("procgroup: either Command or Args must be provided")
	}

	grace := opts.GracePeriod
	if grace <= 0 {
		grace = DefaultGracePeriod
	}
	maxOut := opts.MaxOutputBytes
	if maxOut <= 0 {
		maxOut = DefaultMaxOutputBytes
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if opts.Timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}

	rawShellCmd := ""
	var cmd *exec.Cmd
	if len(opts.Args) > 0 {
		cmd = exec.Command(opts.Args[0], opts.Args[1:]...)
	} else if runtime.GOOS == "windows" {
		cmd = exec.Command("cmd")
		rawShellCmd = opts.Command
	} else {
		cmd = exec.Command("sh", "-c", opts.Command)
	}

	if opts.WorkDir != "" {
		cmd.Dir = opts.WorkDir
	}
	if len(opts.Env) > 0 {
		env := os.Environ()
		for k, v := range opts.Env {
			env = append(env, fmt.Sprintf("%s=%s", k, v))
		}
		cmd.Env = env
	}

	if err := configureProcGroup(cmd, rawShellCmd, opts.RunAsUser); err != nil {
		return nil, fmt.Errorf("procgroup configure: %w", err)
	}

	outBuf := NewTailBuffer(maxOut)
	cmd.Stdout = outBuf
	cmd.Stderr = outBuf

	start := time.Now()
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("procgroup start: %w", err)
	}

	pgHandle := attachProcGroup(cmd)
	defer pgHandle.Close()

	pid := cmd.Process.Pid
	exited := make(chan struct{})
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
		close(exited)
	}()

	var (
		waitErr  error
		timedOut bool
		killed   bool
	)

	select {
	case waitErr = <-waitCh:
	case <-runCtx.Done():
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) && (opts.Timeout > 0 || errors.Is(ctx.Err(), context.DeadlineExceeded)) {
			timedOut = true
		} else {
			killed = true
		}
		pgHandle.Terminate(cmd, grace, exited)
		waitErr = <-waitCh
	}

	res := &Result{
		PID:        pid,
		OutputTail: normalizeOutputUTF8(outBuf.String()),
		TimedOut:   timedOut,
		Killed:     killed,
		Truncated:  outBuf.Truncated(),
		Duration:   time.Since(start),
	}

	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
		} else if timedOut || killed {
			res.ExitCode = -1
		} else {
			res.ExitCode = -1
			return res, waitErr
		}
	}

	return res, nil
}
