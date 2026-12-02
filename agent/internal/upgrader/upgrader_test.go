package upgrader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	scv1 "server-center/proto/gen/go/servercenter/v1"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestUpgraderVerifySHA256SizeCapSelfCheckAtomicSwapAndRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	binPath := filepath.Join(dir, "server-agent")
	if err := os.WriteFile(binPath, []byte("old-binary-v1.0.0"), 0o755); err != nil {
		t.Fatalf("write old binary: %v", err)
	}

	newPayload := []byte("new-binary-v2.0.0-payload")
	sum := sha256.Sum256(newPayload)
	validSHA := hex.EncodeToString(sum[:])

	servePayload := newPayload
	hc := &http.Client{
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body:       io.NopCloser(bytes.NewReader(servePayload)),
			}, nil
		}),
	}

	// 1. Reject tampered SHA-256 without modifying existing binary.
	u1 := New(Options{
		CurrentBinaryPath: binPath,
		HTTPClient:        hc,
		VerifyFn:          func(context.Context, string) (string, error) { return "v2.0.0", nil },
	})
	badSHA := "0000000000000000000000000000000000000000000000000000000000000000"
	res := u1.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId: "cmd-bad-sha",
		Action:    scv1.CommandAction_COMMAND_ACTION_SELF_UPGRADE,
		Target: &scv1.CommandRequest_UpgradeTarget{
			UpgradeTarget: &scv1.SelfUpgradeTarget{
				TargetVersion: "v2.0.0",
				DownloadUrl:   "https://center.test/releases/1/download",
				Sha256Hex:     badSHA,
				SizeBytes:     uint64(len(newPayload)),
			},
		},
	})
	if res.Status != scv1.CommandStatus_COMMAND_STATUS_FAILED {
		t.Fatalf("expected FAILED on sha256 mismatch, got %s", res.Status)
	}
	cur, _ := os.ReadFile(binPath)
	if string(cur) != "old-binary-v1.0.0" {
		t.Fatalf("existing binary modified on failed sha256 check")
	}

	// 2. Reject failed --version self-check without replacing binary.
	u2 := New(Options{
		CurrentBinaryPath: binPath,
		HTTPClient:        hc,
		VerifyFn:          func(context.Context, string) (string, error) { return "", errors.New("corrupt ELF") },
	})
	res2 := u2.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId: "cmd-bad-verify",
		Action:    scv1.CommandAction_COMMAND_ACTION_SELF_UPGRADE,
		Target: &scv1.CommandRequest_UpgradeTarget{
			UpgradeTarget: &scv1.SelfUpgradeTarget{
				TargetVersion: "v2.0.0",
				DownloadUrl:   "https://center.test/releases/1/download",
				Sha256Hex:     validSHA,
				SizeBytes:     uint64(len(newPayload)),
			},
		},
	})
	if res2.Status != scv1.CommandStatus_COMMAND_STATUS_FAILED {
		t.Fatalf("expected FAILED on self-check error, got %s", res2.Status)
	}
	cur, _ = os.ReadFile(binPath)
	if string(cur) != "old-binary-v1.0.0" {
		t.Fatalf("existing binary modified on failed self-check")
	}

	// 3. Reject oversized download exceeding maxBytes cap.
	uCap := New(Options{
		CurrentBinaryPath: binPath,
		HTTPClient:        hc,
		MaxBytes:          10,
		VerifyFn:          func(context.Context, string) (string, error) { return "v2.0.0", nil },
	})
	resCap := uCap.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId: "cmd-oversize",
		Action:    scv1.CommandAction_COMMAND_ACTION_SELF_UPGRADE,
		Target: &scv1.CommandRequest_UpgradeTarget{
			UpgradeTarget: &scv1.SelfUpgradeTarget{
				TargetVersion: "v2.0.0",
				DownloadUrl:   "https://center.test/releases/1/download",
				Sha256Hex:     validSHA,
			},
		},
	})
	if resCap.Status != scv1.CommandStatus_COMMAND_STATUS_FAILED {
		t.Fatalf("expected FAILED on oversized binary, got %s", resCap.Status)
	}

	// 4. Successful upgrade: atomic swap + delayed OnRestart callback.
	var restarted atomic.Bool
	uOK := New(Options{
		CurrentBinaryPath: binPath,
		HTTPClient:        hc,
		VerifyFn:          func(context.Context, string) (string, error) { return "server-agent v2.0.0", nil },
		RestartDelay:      20 * time.Millisecond,
		OnRestart:         func() { restarted.Store(true) },
	})
	resOK := uOK.ExecuteCommand(ctx, &scv1.CommandRequest{
		CommandId: "cmd-ok",
		TaskId:    "task-1",
		Action:    scv1.CommandAction_COMMAND_ACTION_SELF_UPGRADE,
		Target: &scv1.CommandRequest_UpgradeTarget{
			UpgradeTarget: &scv1.SelfUpgradeTarget{
				TargetVersion: "v2.0.0",
				DownloadUrl:   "https://center.test/releases/1/download",
				Sha256Hex:     validSHA,
				SizeBytes:     uint64(len(newPayload)),
			},
		},
	})
	if resOK.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED || resOK.Output != "server-agent v2.0.0" {
		t.Fatalf("expected SUCCEEDED upgrade, got %+v", resOK)
	}
	cur, _ = os.ReadFile(binPath)
	if !bytes.Equal(cur, newPayload) {
		t.Fatalf("binary was not atomically replaced: got %q", string(cur))
	}

	// Wait briefly for delayed OnRestart trigger.
	deadline := time.Now().Add(500 * time.Millisecond)
	for !restarted.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !restarted.Load() {
		t.Fatalf("expected OnRestart callback to fire after upgrade")
	}
}
