package upgrader

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	scv1 "server-center/proto/gen/go/servercenter/v1"
)

// MaxBinaryBytes caps self-upgrade downloads at 64 MiB to protect host disk and memory.
const MaxBinaryBytes int64 = 64 * 1024 * 1024

// Options configures Agent's atomic binary self-upgrader.
type Options struct {
	CurrentBinaryPath string
	HTTPClient        *http.Client
	VerifyFn          func(ctx context.Context, candidatePath string) (string, error)
	OnRestart         func()
	RestartDelay      time.Duration
	MaxBytes          int64
}

// Upgrader handles COMMAND_ACTION_SELF_UPGRADE with streaming download, SHA-256 verification,
// `--version` self-check, atomic binary replacement, and graceful exit for systemd Restart=always.
type Upgrader struct {
	mu           sync.Mutex
	targetPath   string
	httpClient   *http.Client
	verifyFn     func(ctx context.Context, candidatePath string) (string, error)
	onRestart    func()
	restartDelay time.Duration
	maxBytes     int64
}

// New constructs a configured Upgrader.
func New(opts Options) *Upgrader {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 3 * time.Minute}
	}
	verifyFn := opts.VerifyFn
	if verifyFn == nil {
		verifyFn = defaultVerifyBinary
	}
	restartDelay := opts.RestartDelay
	if restartDelay <= 0 {
		restartDelay = 350 * time.Millisecond
	}
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = MaxBinaryBytes
	}
	return &Upgrader{
		targetPath:   strings.TrimSpace(opts.CurrentBinaryPath),
		httpClient:   hc,
		verifyFn:     verifyFn,
		onRestart:    opts.OnRestart,
		restartDelay: restartDelay,
		maxBytes:     maxBytes,
	}
}

// ExecuteCommand executes COMMAND_ACTION_SELF_UPGRADE and returns a CommandResult.
func (u *Upgrader) ExecuteCommand(ctx context.Context, req *scv1.CommandRequest) *scv1.CommandResult {
	res := &scv1.CommandResult{
		CommandId: req.GetCommandId(),
		TaskId:    req.GetTaskId(),
	}
	target := req.GetUpgradeTarget()
	if target == nil {
		return failResult(res, "missing upgrade_target payload")
	}

	versionOut, err := u.Apply(ctx, target)
	if err != nil {
		return failResult(res, err.Error())
	}

	res.Status = scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED
	res.ExitCode = 0
	res.Message = fmt.Sprintf("upgraded binary to %s; restarting agent", target.GetTargetVersion())
	res.Output = versionOut

	// Defer graceful exit briefly so AgentClient can flush CommandResult & bbolt state first.
	if u.onRestart != nil {
		time.AfterFunc(u.restartDelay, u.onRestart)
	}
	return res
}

// Apply downloads, verifies SHA-256, self-tests (`--version`), and atomically replaces the Agent executable.
func (u *Upgrader) Apply(ctx context.Context, target *scv1.SelfUpgradeTarget) (string, error) {
	if target == nil {
		return "", errors.New("upgrader: nil upgrade target")
	}
	downloadURL := strings.TrimSpace(target.GetDownloadUrl())
	expectedSHA := strings.ToLower(strings.TrimSpace(target.GetSha256Hex()))
	if downloadURL == "" {
		return "", errors.New("upgrader: download_url is required")
	}
	if len(expectedSHA) != 64 {
		return "", errors.New("upgrader: sha256_hex must be a 64-character hex digest")
	}
	if _, err := hex.DecodeString(expectedSHA); err != nil {
		return "", errors.New("upgrader: invalid sha256_hex")
	}
	if target.GetSizeBytes() > uint64(u.maxBytes) {
		return "", fmt.Errorf("upgrader: declared binary size %d exceeds max limit %d", target.GetSizeBytes(), u.maxBytes)
	}

	if !u.mu.TryLock() {
		return "", errors.New("upgrader: another self-upgrade is already in progress")
	}
	defer u.mu.Unlock()

	execPath, err := u.resolveExecutablePath()
	if err != nil {
		return "", err
	}
	stageDir := filepath.Dir(execPath)

	// 1. Stream download to same-filesystem staging temp file with hard 64MB cap + SHA-256 calculation.
	tmpPath, written, actualSHA, err := u.downloadToTemp(ctx, downloadURL, stageDir)
	if err != nil {
		return "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if target.GetSizeBytes() > 0 && written != int64(target.GetSizeBytes()) {
		return "", fmt.Errorf("upgrader: size mismatch (downloaded %d, expected %d)", written, target.GetSizeBytes())
	}
	if actualSHA != expectedSHA {
		return "", fmt.Errorf("upgrader: sha256 mismatch (got %s, expected %s)", actualSHA, expectedSHA)
	}

	// 2. Ensure executable permission bit on Unix hosts.
	if runtime.GOOS != "windows" {
		if err := os.Chmod(tmpPath, 0o755); err != nil {
			return "", fmt.Errorf("upgrader: chmod staging binary: %w", err)
		}
	}

	// 3. Self-check new binary via `<candidate> --version` before touching the live binary.
	verifyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	versionOut, err := u.verifyFn(verifyCtx, tmpPath)
	cancel()
	if err != nil {
		return "", fmt.Errorf("upgrader: self-check failed: %w", err)
	}

	// 4. Atomic binary swap.
	if err := replaceBinaryAtomic(tmpPath, execPath); err != nil {
		return "", fmt.Errorf("upgrader: atomic replace failed: %w", err)
	}
	cleanup = false
	return strings.TrimSpace(versionOut), nil
}

func (u *Upgrader) resolveExecutablePath() (string, error) {
	if u.targetPath != "" {
		return filepath.Abs(u.targetPath)
	}
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("upgrader: locate current executable: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		return resolved, nil
	}
	return exe, nil
}

func (u *Upgrader) downloadToTemp(ctx context.Context, downloadURL, stageDir string) (string, int64, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
	if err != nil {
		return "", 0, "", fmt.Errorf("upgrader: build download request: %w", err)
	}
	resp, err := u.httpClient.Do(req)
	if err != nil {
		return "", 0, "", fmt.Errorf("upgrader: download failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", 0, "", fmt.Errorf("upgrader: download returned HTTP %d", resp.StatusCode)
	}

	tmp, err := os.CreateTemp(stageDir, ".server-agent-upgrade-*.tmp")
	if err != nil {
		return "", 0, "", fmt.Errorf("upgrader: create staging file: %w", err)
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	limited := io.LimitReader(resp.Body, u.maxBytes+1)
	written, err := io.Copy(io.MultiWriter(tmp, hasher), limited)
	if err != nil {
		return "", 0, "", fmt.Errorf("upgrader: stream download failed: %w", err)
	}
	if written > u.maxBytes {
		return "", 0, "", fmt.Errorf("upgrader: downloaded binary exceeds max size limit (%d bytes)", u.maxBytes)
	}
	if written == 0 {
		return "", 0, "", errors.New("upgrader: downloaded binary is empty")
	}
	if err := tmp.Sync(); err != nil {
		return "", 0, "", fmt.Errorf("upgrader: sync staging file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", 0, "", fmt.Errorf("upgrader: close staging file: %w", err)
	}

	success = true
	return tmpPath, written, hex.EncodeToString(hasher.Sum(nil)), nil
}

func defaultVerifyBinary(ctx context.Context, candidatePath string) (string, error) {
	cmd := exec.CommandContext(ctx, candidatePath, "--version")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("exec --version: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" {
		return "", errors.New("--version produced empty output")
	}
	return trimmed, nil
}

func replaceBinaryAtomic(newPath, targetPath string) error {
	if runtime.GOOS != "windows" {
		return os.Rename(newPath, targetPath)
	}
	// On Windows, a running executable cannot be overwritten directly, but can be moved aside first.
	backupPath := targetPath + ".old"
	_ = os.Remove(backupPath)
	hadExisting := false
	if _, err := os.Stat(targetPath); err == nil {
		hadExisting = true
		if err := os.Rename(targetPath, backupPath); err != nil {
			return err
		}
	}
	if err := os.Rename(newPath, targetPath); err != nil {
		if hadExisting {
			_ = os.Rename(backupPath, targetPath)
		}
		return err
	}
	_ = os.Remove(backupPath)
	return nil
}

func failResult(res *scv1.CommandResult, msg string) *scv1.CommandResult {
	res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
	res.ExitCode = 1
	res.Message = msg
	return res
}
