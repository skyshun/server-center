package release

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"

	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

type fakeControlStream struct {
	grpc.ServerStream
	onSend func(*scv1.CenterControlFrame) error
}

func (f *fakeControlStream) Send(frame *scv1.CenterControlFrame) error {
	return f.onSend(frame)
}

func (f *fakeControlStream) Recv() (*scv1.AgentControlFrame, error) { return nil, nil }

func TestReleaseUploadSignedDownloadAndCanaryRollout(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	hub := eventhub.New(16)
	sessMgr := session.NewManager(st, hub, log.Default())

	// Seed 4 nodes: 2 online linux/amd64 canary nodes, 1 online linux/arm64 node (wrong arch), 1 offline linux/amd64.
	nodes := []*model.Node{
		{ID: "node-a", Name: "a", Hostname: "a", PrimaryIP: "10.0.0.1", OSInfo: model.NodeOSInfo{OS: "linux", Arch: "amd64"}, Labels: map[string]string{"env": "canary"}, Status: model.NodeStatusOnline},
		{ID: "node-b", Name: "b", Hostname: "b", PrimaryIP: "10.0.0.2", OSInfo: model.NodeOSInfo{OS: "linux", Arch: "amd64"}, Labels: map[string]string{"env": "canary"}, Status: model.NodeStatusOnline},
		{ID: "node-arm", Name: "arm", Hostname: "arm", PrimaryIP: "10.0.0.3", OSInfo: model.NodeOSInfo{OS: "linux", Arch: "arm64"}, Labels: map[string]string{"env": "canary"}, Status: model.NodeStatusOnline},
		{ID: "node-off", Name: "off", Hostname: "off", PrimaryIP: "10.0.0.4", OSInfo: model.NodeOSInfo{OS: "linux", Arch: "amd64"}, Labels: map[string]string{"env": "canary"}, Status: model.NodeStatusOffline},
	}
	for _, n := range nodes {
		n.LabelsJSON = model.MarshalJSONString(n.Labels, "{}")
		n.OSInfoJSON = model.MarshalJSONString(n.OSInfo, "{}")
		n.IPAddrsJSON = "[]"
		n.DriversJSON = "[]"
		if err := st.UpsertNode(ctx, n); err != nil {
			t.Fatalf("upsert node %s: %v", n.ID, err)
		}
	}

	var receivedFrames []*scv1.CenterControlFrame
	for _, onlineID := range []string{"node-a", "node-b", "node-arm"} {
		nid := onlineID
		sessMgr.Register(nid, &fakeControlStream{
			onSend: func(f *scv1.CenterControlFrame) error {
				receivedFrames = append(receivedFrames, f)
				return nil
			},
		}, func() {})
	}

	mgr := NewManager(Options{
		Store:         st,
		Sessions:      sessMgr,
		ReleasesDir:   t.TempDir(),
		PublicBaseURL: "https://center.example.com",
		SigningKey:    "test-release-signing-key",
	})

	binaryData := []byte("fake-elf-agent-binary-v1.5.0")
	expectedSum := sha256.Sum256(binaryData)
	expectedHex := hex.EncodeToString(expectedSum[:])

	// 1. Upload release and verify auto-computed SHA-256 + persisted file.
	rel, err := mgr.Upload(ctx, UploadInput{
		Version:      "v1.5.0",
		OS:           "linux",
		Arch:         "amd64",
		FileName:     "server-agent-linux-amd64",
		ReleaseNotes: "Phase 3 canary build",
		GraySelector: map[string]string{"env": "canary"},
		UploadedBy:   "admin",
		Body:         bytes.NewReader(binaryData),
	})
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if rel.SHA256Hex != expectedHex || rel.SizeBytes != int64(len(binaryData)) {
		t.Fatalf("unexpected release digest/size: %+v", rel)
	}
	if _, err := os.Stat(rel.FilePath); err != nil {
		t.Fatalf("release file missing on disk: %v", err)
	}

	// 2. Verify signed download URL validation and expiry.
	now := time.Unix(1700000000, 0)
	mgr.nowFn = func() time.Time { return now }
	sig := mgr.computeDownloadSig(rel.ID, now.Add(10*time.Minute).Unix())
	if !mgr.VerifyDownloadSignature(rel.ID, "1700000600", sig) {
		t.Fatalf("expected valid signature")
	}
	if mgr.VerifyDownloadSignature(rel.ID, "1700000600", "deadbeef") {
		t.Fatalf("expected invalid signature rejected")
	}
	now = now.Add(20 * time.Minute)
	if mgr.VerifyDownloadSignature(rel.ID, "1700000600", sig) {
		t.Fatalf("expected expired signature rejected")
	}

	// 3. Canary rollout with CanaryCount=1: should dispatch to node-a only, skipping node-arm and node-off.
	rollout, err := mgr.DispatchRollout(ctx, RolloutRequest{
		ReleaseID:   rel.ID,
		CanaryCount: 1,
		OperatorID:  "admin",
	})
	if err != nil {
		t.Fatalf("DispatchRollout failed: %v", err)
	}
	if len(rollout.MatchedNodes) != 1 || rollout.MatchedNodes[0] != "node-a" {
		t.Fatalf("expected canary node-a only, got matched=%v skipped=%v", rollout.MatchedNodes, rollout.SkippedNodes)
	}
	if len(receivedFrames) != 1 {
		t.Fatalf("expected 1 SELF_UPGRADE frame sent, got %d", len(receivedFrames))
	}
	cmd := receivedFrames[0].GetCommandReq()
	if cmd == nil || cmd.GetAction() != scv1.CommandAction_COMMAND_ACTION_SELF_UPGRADE {
		t.Fatalf("expected COMMAND_ACTION_SELF_UPGRADE, got %+v", cmd)
	}
	if cmd.GetUpgradeTarget().GetSha256Hex() != expectedHex || cmd.GetUpgradeTarget().GetTargetVersion() != "v1.5.0" {
		t.Fatalf("unexpected upgrade target: %+v", cmd.GetUpgradeTarget())
	}

	// 4. Delete removes DB record and file artifact cleanly.
	if _, err := mgr.Delete(ctx, rel.ID); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := os.Stat(rel.FilePath); !os.IsNotExist(err) {
		t.Fatalf("expected release file deleted from disk")
	}
}
