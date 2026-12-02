package release

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"server-center/center/internal/model"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

// MaxBinaryBytes caps uploaded Agent release binaries at 64 MiB.
const MaxBinaryBytes int64 = 64 * 1024 * 1024

// Options configures Center's multi-arch Agent release repository and canary rollout manager.
type Options struct {
	Store         *store.Store
	Sessions      *session.Manager
	ReleasesDir   string
	PublicBaseURL string
	SigningKey    string
}

// UploadInput holds metadata and binary stream for a new Agent release upload.
type UploadInput struct {
	Version      string
	OS           string
	Arch         string
	FileName     string
	ReleaseNotes string
	GraySelector map[string]string
	UploadedBy   string
	Body         io.Reader
}

// RolloutRequest configures a targeted or label-selected canary Agent self-upgrade dispatch.
type RolloutRequest struct {
	ReleaseID     uint64            `json:"release_id"`
	NodeIDs       []string          `json:"node_ids,omitempty"`
	LabelSelector map[string]string `json:"label_selector,omitempty"`
	CanaryCount   int               `json:"canary_count,omitempty"`
	DownloadBase  string            `json:"download_base_url,omitempty"`
	OperatorID    string            `json:"-"`
}

// RolloutResult summarizes matched targets and the dispatched AsyncTask.
type RolloutResult struct {
	Release      *model.AgentRelease `json:"release"`
	MatchedNodes []string            `json:"matched_nodes"`
	SkippedNodes []string            `json:"skipped_nodes,omitempty"`
	Task         *model.AsyncTask    `json:"task"`
}

// Manager owns Agent release storage, SHA-256 verification, signed download URLs, and canary rollout dispatch.
type Manager struct {
	store         *store.Store
	sessions      *session.Manager
	releasesDir   string
	publicBaseURL string
	signingKey    []byte
	nowFn         func() time.Time
}

// NewManager creates a release Manager.
func NewManager(opts Options) *Manager {
	dir := strings.TrimSpace(opts.ReleasesDir)
	if dir == "" {
		dir = "./data/releases"
	}
	baseURL := strings.TrimRight(strings.TrimSpace(opts.PublicBaseURL), "/")
	if baseURL == "" {
		baseURL = "http://127.0.0.1:8080"
	}
	key := strings.TrimSpace(opts.SigningKey)
	if key == "" {
		key = "sc-default-release-signing-key"
	}
	return &Manager{
		store:         opts.Store,
		sessions:      opts.Sessions,
		releasesDir:   dir,
		publicBaseURL: baseURL,
		signingKey:    []byte(key),
		nowFn:         time.Now,
	}
}

// Upload streams an Agent binary to disk while computing SHA-256, validates size <= 64MB, and persists metadata.
func (m *Manager) Upload(ctx context.Context, in UploadInput) (*model.AgentRelease, error) {
	version := strings.TrimSpace(in.Version)
	targetOS := strings.ToLower(strings.TrimSpace(in.OS))
	targetArch := strings.ToLower(strings.TrimSpace(in.Arch))
	if version == "" {
		return nil, errors.New("version is required")
	}
	if targetOS != "linux" && targetOS != "windows" {
		return nil, fmt.Errorf("unsupported os %q (expected linux or windows)", targetOS)
	}
	if targetArch != "amd64" && targetArch != "arm64" {
		return nil, fmt.Errorf("unsupported arch %q (expected amd64 or arm64)", targetArch)
	}
	if in.Body == nil {
		return nil, errors.New("binary file stream is required")
	}
	if err := os.MkdirAll(m.releasesDir, 0o755); err != nil {
		return nil, fmt.Errorf("create releases dir: %w", err)
	}

	tmp, err := os.CreateTemp(m.releasesDir, ".upload-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("create temp release file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	limited := io.LimitReader(in.Body, MaxBinaryBytes+1)
	written, err := io.Copy(io.MultiWriter(tmp, hasher), limited)
	if err != nil {
		return nil, fmt.Errorf("save uploaded binary: %w", err)
	}
	if written == 0 {
		return nil, errors.New("uploaded binary is empty")
	}
	if written > MaxBinaryBytes {
		return nil, fmt.Errorf("uploaded binary exceeds maximum size (%d bytes)", MaxBinaryBytes)
	}
	if err := tmp.Sync(); err != nil {
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, err
	}

	shaHex := hex.EncodeToString(hasher.Sum(nil))
	ext := ""
	if targetOS == "windows" {
		ext = ".exe"
	}
	safeVer := sanitizePathToken(version)
	diskName := fmt.Sprintf("server-agent_%s_%s_%s_%s%s", safeVer, targetOS, targetArch, shaHex[:12], ext)
	finalPath := filepath.Join(m.releasesDir, diskName)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return nil, fmt.Errorf("finalize release binary: %w", err)
	}
	cleanup = false

	fileName := strings.TrimSpace(in.FileName)
	if fileName == "" {
		fileName = fmt.Sprintf("server-agent-%s-%s-%s%s", safeVer, targetOS, targetArch, ext)
	}
	uploadedBy := strings.TrimSpace(in.UploadedBy)
	if uploadedBy == "" {
		uploadedBy = "system"
	}

	rel := &model.AgentRelease{
		Version:      version,
		OS:           targetOS,
		Arch:         targetArch,
		FileName:     filepath.Base(fileName),
		FilePath:     finalPath,
		SizeBytes:    written,
		SHA256Hex:    shaHex,
		ReleaseNotes: strings.TrimSpace(in.ReleaseNotes),
		GraySelector: in.GraySelector,
		UploadedBy:   uploadedBy,
	}
	if err := m.store.CreateAgentRelease(ctx, rel); err != nil {
		_ = os.Remove(finalPath)
		return nil, err
	}
	return rel, nil
}

// Delete removes both the database record and the stored binary artifact.
func (m *Manager) Delete(ctx context.Context, id uint64) (*model.AgentRelease, error) {
	rel, err := m.store.GetAgentRelease(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := m.store.DeleteAgentRelease(ctx, id); err != nil {
		return nil, err
	}
	if rel.FilePath != "" {
		_ = os.Remove(rel.FilePath)
	}
	return rel, nil
}

// SignedDownloadURL builds a time-limited HMAC-authenticated download URL for Agents.
func (m *Manager) SignedDownloadURL(baseURL string, releaseID uint64, ttl time.Duration) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = m.publicBaseURL
	}
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	exp := m.nowFn().Add(ttl).Unix()
	sig := m.computeDownloadSig(releaseID, exp)
	return fmt.Sprintf("%s/api/v1/releases/%d/download?exp=%d&sig=%s", base, releaseID, exp, sig)
}

// VerifyDownloadSignature validates the HMAC signature and expiration timestamp on a release download request.
func (m *Manager) VerifyDownloadSignature(releaseID uint64, expStr, sigHex string) bool {
	exp, err := strconv.ParseInt(strings.TrimSpace(expStr), 10, 64)
	if err != nil || exp <= 0 {
		return false
	}
	if m.nowFn().Unix() > exp {
		return false
	}
	expected := m.computeDownloadSig(releaseID, exp)
	return hmac.Equal([]byte(strings.ToLower(strings.TrimSpace(sigHex))), []byte(expected))
}

func (m *Manager) computeDownloadSig(releaseID uint64, exp int64) string {
	mac := hmac.New(sha256.New, m.signingKey)
	_, _ = fmt.Fprintf(mac, "release:%d:exp:%d", releaseID, exp)
	return hex.EncodeToString(mac.Sum(nil))
}

// DispatchRollout selects matching online nodes (by explicit NodeIDs or LabelSelector + OS/Arch match + optional CanaryCount)
// and dispatches COMMAND_ACTION_SELF_UPGRADE via AsyncTask.
func (m *Manager) DispatchRollout(ctx context.Context, req RolloutRequest) (*RolloutResult, error) {
	if m.sessions == nil {
		return nil, errors.New("release: session manager not configured")
	}
	rel, err := m.store.GetAgentRelease(ctx, req.ReleaseID)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(rel.FilePath); err != nil {
		return nil, fmt.Errorf("release artifact missing on disk: %w", err)
	}

	nodes, err := m.store.ListNodes(ctx, "", "")
	if err != nil {
		return nil, err
	}

	explicitSet := make(map[string]bool, len(req.NodeIDs))
	for _, id := range req.NodeIDs {
		if s := strings.TrimSpace(id); s != "" {
			explicitSet[s] = true
		}
	}

	// Default to release's configured GraySelector when neither explicit NodeIDs nor LabelSelector were provided.
	selector := req.LabelSelector
	if len(explicitSet) == 0 && len(selector) == 0 && len(rel.GraySelector) > 0 {
		selector = rel.GraySelector
	}

	var matched []model.Node
	var skipped []string
	for _, n := range nodes {
		if len(explicitSet) > 0 && !explicitSet[n.ID] {
			continue
		}
		if len(selector) > 0 && !labelsMatch(n.Labels, selector) {
			continue
		}
		if !m.sessions.IsOnline(n.ID) {
			skipped = append(skipped, fmt.Sprintf("%s(offline)", n.ID))
			continue
		}
		if !strings.EqualFold(n.OSInfo.OS, rel.OS) || !strings.EqualFold(n.OSInfo.Arch, rel.Arch) {
			skipped = append(skipped, fmt.Sprintf("%s(arch:%s/%s)", n.ID, n.OSInfo.OS, n.OSInfo.Arch))
			continue
		}
		matched = append(matched, n)
	}

	sort.Slice(matched, func(i, j int) bool {
		return matched[i].ID < matched[j].ID
	})
	if req.CanaryCount > 0 && len(matched) > req.CanaryCount {
		matched = matched[:req.CanaryCount]
	}
	if len(matched) == 0 {
		return nil, fmt.Errorf("no online %s/%s nodes matched rollout selector (skipped: %v)", rel.OS, rel.Arch, skipped)
	}

	downloadURL := m.SignedDownloadURL(req.DownloadBase, rel.ID, 30*time.Minute)
	targets := make([]session.DispatchTarget, 0, len(matched))
	matchedIDs := make([]string, 0, len(matched))
	for _, n := range matched {
		matchedIDs = append(matchedIDs, n.ID)
		targets = append(targets, session.DispatchTarget{
			NodeID:     n.ID,
			TargetName: fmt.Sprintf("agent@%s -> %s", n.ID, rel.Version),
			Request: &scv1.CommandRequest{
				Action:     scv1.CommandAction_COMMAND_ACTION_SELF_UPGRADE,
				TimeoutSec: 180,
				Target: &scv1.CommandRequest_UpgradeTarget{
					UpgradeTarget: &scv1.SelfUpgradeTarget{
						TargetVersion: rel.Version,
						DownloadUrl:   downloadURL,
						Sha256Hex:     rel.SHA256Hex,
						SizeBytes:     uint64(rel.SizeBytes),
					},
				},
			},
		})
	}

	title := fmt.Sprintf("灰度升级 Agent 至 %s (%s/%s, %d 台)", rel.Version, rel.OS, rel.Arch, len(targets))
	operator := strings.TrimSpace(req.OperatorID)
	if operator == "" {
		operator = "system"
	}
	task, err := m.sessions.DispatchAsyncTask(ctx, "AGENT_SELF_UPGRADE", title, operator, targets)
	if err != nil {
		return nil, err
	}

	return &RolloutResult{
		Release:      rel,
		MatchedNodes: matchedIDs,
		SkippedNodes: skipped,
		Task:         task,
	}, nil
}

func labelsMatch(nodeLabels, selector map[string]string) bool {
	for k, want := range selector {
		if strings.TrimSpace(nodeLabels[k]) != strings.TrimSpace(want) {
			return false
		}
	}
	return true
}

func sanitizePathToken(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "._-")
	if out == "" {
		return "release"
	}
	return out
}
