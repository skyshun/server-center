package audit_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"server-center/center/internal/audit"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
)

func TestComputeUnifiedDiff(t *testing.T) {
	before := "[program:worker]\ncommand=/usr/bin/worker --threads=2\nautostart=true\nnumprocs=2\n"
	after := "[program:worker]\ncommand=/usr/bin/worker --threads=4\nautostart=true\nnumprocs=4\n"

	diff := audit.ComputeUnifiedDiff(before, after, "worker.conf (old)", "worker.conf (new)")
	if !strings.Contains(diff, "--- worker.conf (old)") || !strings.Contains(diff, "+++ worker.conf (new)") {
		t.Fatalf("missing unified diff header:\n%s", diff)
	}
	if !strings.Contains(diff, "-command=/usr/bin/worker --threads=2") || !strings.Contains(diff, "+command=/usr/bin/worker --threads=4") {
		t.Fatalf("missing expected changed command lines:\n%s", diff)
	}
	if !strings.Contains(diff, "-numprocs=2") || !strings.Contains(diff, "+numprocs=4") {
		t.Fatalf("missing expected changed numprocs lines:\n%s", diff)
	}
	if audit.ComputeUnifiedDiff(before, before, "a", "b") != "" {
		t.Fatal("identical inputs should produce empty diff")
	}
}

func TestSecretRedactionAndAppendOnlyRecord(t *testing.T) {
	st, err := store.Open("sqlite", filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer st.Close()

	hub := eventhub.New(8)
	rec := audit.New(st, hub)

	entry, err := rec.Record(context.Background(), audit.EntryInput{
		OperatorID:    1,
		OperatorName:  "admin",
		SourceIP:      "10.0.0.5",
		Module:        "ALERT",
		Action:        "ALERT_CHANNEL_UPDATE",
		TargetSummary: "channel:dingtalk",
		Before: map[string]any{
			"name":   "ding-v1",
			"secret": "SEC_OLD_SECRET_123",
			"nested": map[string]any{
				"smtp_password": "old_smtp_password",
				"webhook_url":   "https://oapi.dingtalk.com/v1",
			},
		},
		After: map[string]any{
			"name":   "ding-v2",
			"secret": "SEC_NEW_SECRET_456",
			"nested": map[string]any{
				"smtp_password": "new_smtp_password",
				"webhook_url":   "https://oapi.dingtalk.com/v2",
			},
		},
		ResultStatus: model.AuditResultSucceeded,
	})
	if err != nil {
		t.Fatalf("Record failed: %v", err)
	}
	if entry.ID == 0 || entry.TraceID == "" {
		t.Fatalf("expected persisted audit entry with ID & TraceID, got %+v", entry)
	}

	// Ensure NO plaintext secrets leak into BeforeJSON, AfterJSON, or DiffText!
	combined := entry.BeforeJSON + "\n" + entry.AfterJSON + "\n" + entry.DiffText
	for _, secret := range []string{"SEC_OLD_SECRET_123", "SEC_NEW_SECRET_456", "old_smtp_password", "new_smtp_password"} {
		if strings.Contains(combined, secret) {
			t.Fatalf("secret %q leaked into audit log:\n%s", secret, combined)
		}
	}
	if !strings.Contains(entry.DiffText, `-  "name": "ding-v1"`) || !strings.Contains(entry.DiffText, `+  "name": "ding-v2"`) {
		t.Fatalf("expected unified diff to highlight name change:\n%s", entry.DiffText)
	}

	// Verify raw INI text redaction as well.
	rawSan := audit.SanitizeRawText("[program:app]\npassword=supersecret\ncommand=/bin/app\n")
	if strings.Contains(rawSan, "supersecret") || !strings.Contains(rawSan, "password=******") {
		t.Fatalf("SanitizeRawText failed: %q", rawSan)
	}
}
