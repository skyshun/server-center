package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"server-center/center/internal/auth"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
	"server-center/pkg/crypto"
)

const (
	ctxTraceIDKey  = "audit_trace_id"
	ctxSnapshotKey = "audit_snapshot"
	ctxRecordedKey = "audit_recorded"

	redactedValue = "******"
	maxBodyBytes  = 256 * 1024
)

var sensitiveKeyFragments = []string{
	"password",
	"secret",
	"token",
	"authorization",
	"api_key",
	"apikey",
	"private_key",
	"passphrase",
	"dsn",
	"encrypted_config",
	"credential",
}

// Snapshot carries optional structured before/after state attached by a handler for rich Diff auditing.
type Snapshot struct {
	Module        string
	Action        string
	TargetSummary string
	Before        any
	After         any
	// Optional raw text overrides (e.g. Supervisor .conf content) to produce human-readable text Unified Diff.
	RawBeforeText string
	RawAfterText  string
	HasRawDiff    bool
}

// EntryInput defines one audit event to persist via Recorder.Record.
type EntryInput struct {
	TraceID       string
	OperatorID    uint64
	OperatorName  string
	SourceIP      string
	UserAgent     string
	Module        string
	Action        string
	TargetSummary string
	Before        any
	After         any
	RawBeforeText string
	RawAfterText  string
	HasRawDiff    bool
	ResultStatus  string
}

// Recorder is an append-only security audit logger with automatic secret redaction and Unified Diff generation.
type Recorder struct {
	store *store.Store
	hub   *eventhub.Hub
}

// New creates an append-only audit Recorder.
func New(st *store.Store, hub *eventhub.Hub) *Recorder {
	return &Recorder{
		store: st,
		hub:   hub,
	}
}

// Record sanitizes Before/After payloads, computes Unified Diff, appends to audit_logs, and broadcasts SSE.
func (r *Recorder) Record(ctx context.Context, in EntryInput) (*model.AuditLog, error) {
	if r == nil || r.store == nil {
		return nil, nil
	}
	traceID := strings.TrimSpace(in.TraceID)
	if traceID == "" {
		traceID = newTraceID()
	}

	beforeJSON := MarshalSanitizedJSON(in.Before)
	afterJSON := MarshalSanitizedJSON(in.After)

	var diffText string
	if in.HasRawDiff {
		diffText = ComputeUnifiedDiff(
			SanitizeRawText(in.RawBeforeText),
			SanitizeRawText(in.RawAfterText),
			"before",
			"after",
		)
	} else if beforeJSON != "" || afterJSON != "" {
		diffText = ComputeUnifiedDiff(beforeJSON, afterJSON, "before.json", "after.json")
	}

	status := strings.ToUpper(strings.TrimSpace(in.ResultStatus))
	if status == "" {
		status = model.AuditResultSucceeded
	}
	module := strings.ToUpper(strings.TrimSpace(in.Module))
	if module == "" {
		module = "SYSTEM"
	}
	action := strings.ToUpper(strings.TrimSpace(in.Action))
	if action == "" {
		action = "WRITE"
	}

	entry := &model.AuditLog{
		TraceID:       traceID,
		OperatorID:    in.OperatorID,
		OperatorName:  in.OperatorName,
		SourceIP:      in.SourceIP,
		UserAgent:     truncateStr(in.UserAgent, 250),
		Module:        module,
		Action:        action,
		TargetSummary: truncateStr(in.TargetSummary, 250),
		BeforeJSON:    beforeJSON,
		AfterJSON:     afterJSON,
		DiffText:      diffText,
		ResultStatus:  status,
		CreatedAt:     time.Now(),
	}
	if err := r.store.AppendAuditLog(ctx, entry); err != nil {
		return nil, err
	}
	if r.hub != nil {
		r.hub.Publish("audit.appended", entry)
	}
	return entry, nil
}

// SetSnapshot attaches rich before/after change data to the current Gin request context
// so AuditWriteMiddleware automatically records the exact sanitized Unified Diff.
func SetSnapshot(c *gin.Context, snap Snapshot) {
	if c == nil {
		return
	}
	c.Set(ctxSnapshotKey, snap)
}

// TraceID returns the active trace_id for the Gin request.
func TraceID(c *gin.Context) string {
	if c == nil {
		return ""
	}
	if v, ok := c.Get(ctxTraceIDKey); ok {
		if s, ok := v.(string); ok && s != "" {
			return s
		}
	}
	return ""
}

// RecordDenied appends a DENIED audit log entry for an RBAC permission or node-scope rejection
// and marks the request as audited so middleware does not emit a duplicate FAILED row.
func RecordDenied(c *gin.Context, rec *Recorder, claims *auth.UserClaims, module, action, targetSummary, reason string) {
	if c != nil {
		c.Set(ctxRecordedKey, true)
	}
	if rec == nil {
		return
	}
	var opID uint64
	opName := "anonymous"
	if claims != nil {
		opID = claims.UserID
		opName = claims.Username
	}
	srcIP := ""
	ua := ""
	traceID := ""
	reqCtx := context.Background()
	if c != nil {
		srcIP = c.ClientIP()
		ua = c.Request.UserAgent()
		traceID = TraceID(c)
		reqCtx = c.Request.Context()
	}
	_, _ = rec.Record(reqCtx, EntryInput{
		TraceID:       traceID,
		OperatorID:    opID,
		OperatorName:  opName,
		SourceIP:      srcIP,
		UserAgent:     ua,
		Module:        module,
		Action:        action,
		TargetSummary: targetSummary,
		After:         map[string]any{"denied_reason": reason},
		ResultStatus:  model.AuditResultDenied,
	})
}

type replayReadCloser struct {
	io.Reader
	io.Closer
}

// Middleware intercepts all authenticated write operations (POST/PUT/PATCH/DELETE),
// assigns an X-Trace-ID, and appends an immutable sanitized audit entry with Unified Diff.
func Middleware(rec *Recorder, getClaims func(*gin.Context) *auth.UserClaims) gin.HandlerFunc {
	return func(c *gin.Context) {
		traceID := strings.TrimSpace(c.GetHeader("X-Trace-ID"))
		if traceID == "" {
			traceID = newTraceID()
		}
		c.Set(ctxTraceIDKey, traceID)
		c.Header("X-Trace-ID", traceID)

		method := c.Request.Method
		isWrite := method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch || method == http.MethodDelete
		if !isWrite || rec == nil {
			c.Next()
			return
		}

		// Capture a bounded copy of non-binary request JSON bodies as fallback After snapshot,
		// without ever truncating c.Request.Body (and skip multipart/binary uploads completely).
		var rawBody []byte
		contentType := strings.ToLower(strings.TrimSpace(c.GetHeader("Content-Type")))
		isBinaryUpload := strings.HasPrefix(contentType, "multipart/form-data") ||
			strings.HasPrefix(contentType, "application/octet-stream")
		if c.Request.Body != nil && !isBinaryUpload {
			origBody := c.Request.Body
			rawBody, _ = io.ReadAll(io.LimitReader(origBody, maxBodyBytes))
			c.Request.Body = replayReadCloser{
				Reader: io.MultiReader(bytes.NewReader(rawBody), origBody),
				Closer: origBody,
			}
		}

		c.Next()

		// Skip if already explicitly recorded (e.g. RBAC DENIED).
		if recorded, ok := c.Get(ctxRecordedKey); ok && recorded == true {
			return
		}

		claims := getClaims(c)
		if claims == nil {
			// Unauthenticated requests are rejected by authMiddleware before reaching protected handlers.
			return
		}

		statusCode := c.Writer.Status()
		resultStatus := model.AuditResultSucceeded
		if statusCode == http.StatusForbidden {
			resultStatus = model.AuditResultDenied
		} else if statusCode >= 400 {
			resultStatus = model.AuditResultFailed
		}

		module, action := inferModuleAndAction(method, c.FullPath(), c.Request.URL.Path)
		targetSummary := fmt.Sprintf("%s %s", method, c.Request.URL.Path)

		in := EntryInput{
			TraceID:       traceID,
			OperatorID:    claims.UserID,
			OperatorName:  claims.Username,
			SourceIP:      c.ClientIP(),
			UserAgent:     c.Request.UserAgent(),
			Module:        module,
			Action:        action,
			TargetSummary: targetSummary,
			ResultStatus:  resultStatus,
		}

		if v, ok := c.Get(ctxSnapshotKey); ok {
			if snap, ok := v.(Snapshot); ok {
				if snap.Module != "" {
					in.Module = snap.Module
				}
				if snap.Action != "" {
					in.Action = snap.Action
				}
				if snap.TargetSummary != "" {
					in.TargetSummary = snap.TargetSummary
				}
				in.Before = snap.Before
				in.After = snap.After
				in.RawBeforeText = snap.RawBeforeText
				in.RawAfterText = snap.RawAfterText
				in.HasRawDiff = snap.HasRawDiff
			}
		}

		// Fallback to sanitized request body when handler didn't supply explicit After state.
		if in.After == nil && !in.HasRawDiff && len(bytes.TrimSpace(rawBody)) > 0 {
			var parsed any
			if err := json.Unmarshal(rawBody, &parsed); err == nil {
				in.After = parsed
			}
		}

		_, _ = rec.Record(c.Request.Context(), in)
	}
}

func inferModuleAndAction(method, fullPath, rawPath string) (string, string) {
	p := fullPath
	if p == "" {
		p = rawPath
	}
	lower := strings.ToLower(p)
	module := "SYSTEM"
	switch {
	case strings.Contains(lower, "/nodes") || strings.Contains(lower, "/bootstrap-tokens"):
		module = "NODE"
	case strings.Contains(lower, "/processes"):
		module = "PROCESS"
	case strings.Contains(lower, "/cron"):
		module = "CRON"
	case strings.Contains(lower, "/alert"):
		module = "ALERT"
	case strings.Contains(lower, "/queue"):
		module = "QUEUE"
	case strings.Contains(lower, "/rbac"):
		module = "RBAC"
	case strings.Contains(lower, "/releases") || strings.Contains(lower, "/upgrade"):
		module = "UPGRADE"
	}

	clean := strings.TrimPrefix(lower, "/api/v1/")
	clean = strings.NewReplacer("/", "_", ":", "", "-", "_").Replace(clean)
	action := strings.ToUpper(fmt.Sprintf("%s_%s", method, clean))
	return module, action
}

// --- Secret Redaction ---

// SanitizeValue recursively redacts sensitive fields from maps, slices, or structs.
func SanitizeValue(v any) any {
	if v == nil {
		return nil
	}
	// Normalize arbitrary Go structs to JSON-native maps/slices so field json tags and redaction apply uniformly.
	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	var generic any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return v
	}
	return redactRecursive(generic)
}

// MarshalSanitizedJSON returns deterministic pretty-printed JSON with sensitive fields redacted as "******".
func MarshalSanitizedJSON(v any) string {
	if v == nil {
		return ""
	}
	sanitized := SanitizeValue(v)
	raw, err := json.MarshalIndent(sanitized, "", "  ")
	if err != nil {
		return ""
	}
	return string(raw)
}

// SanitizeRawText redacts secret/password assignments inside INI/conf text files.
func SanitizeRawText(text string) string {
	if text == "" {
		return ""
	}
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, ";") {
			continue
		}
		if eq := strings.IndexByte(line, '='); eq > 0 {
			key := strings.ToLower(strings.TrimSpace(line[:eq]))
			if isSensitiveKey(key) {
				lines[i] = line[:eq+1] + redactedValue
			}
		}
	}
	return strings.Join(lines, "\n")
}

func redactRecursive(v any) any {
	switch val := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, child := range val {
			if isSensitiveKey(k) {
				if s, ok := child.(string); ok && strings.TrimSpace(s) == "" {
					out[k] = ""
				} else if child != nil {
					out[k] = redactedValue
				} else {
					out[k] = nil
				}
				continue
			}
			out[k] = redactRecursive(child)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = redactRecursive(item)
		}
		return out
	default:
		return v
	}
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	for _, frag := range sensitiveKeyFragments {
		if strings.Contains(lower, frag) {
			return true
		}
	}
	return false
}

// --- Pure-Go Unified Diff Generator ---

type diffOp struct {
	kind byte // ' ', '-', '+'
	line string
}

// ComputeUnifiedDiff generates a standard Unified Diff (3 lines context) between beforeText and afterText.
// Returns "" when both inputs are identical.
func ComputeUnifiedDiff(beforeText, afterText, beforeLabel, afterLabel string) string {
	beforeText = strings.ReplaceAll(beforeText, "\r\n", "\n")
	afterText = strings.ReplaceAll(afterText, "\r\n", "\n")
	if beforeText == afterText {
		return ""
	}
	if beforeLabel == "" {
		beforeLabel = "before"
	}
	if afterLabel == "" {
		afterLabel = "after"
	}

	a := splitLines(beforeText)
	b := splitLines(afterText)
	ops := lcsDiff(a, b)

	// Guard against giant payloads (fallback to simple replace diff if over 2000 lines).
	const contextLines = 3
	type hunkRange struct{ start, end int }
	var changeIndices []int
	for i, op := range ops {
		if op.kind != ' ' {
			changeIndices = append(changeIndices, i)
		}
	}
	if len(changeIndices) == 0 {
		return ""
	}

	var hunks []hunkRange
	curStart := max(0, changeIndices[0]-contextLines)
	curEnd := min(len(ops), changeIndices[0]+contextLines+1)
	for _, idx := range changeIndices[1:] {
		nextStart := max(0, idx-contextLines)
		nextEnd := min(len(ops), idx+contextLines+1)
		if nextStart <= curEnd {
			curEnd = nextEnd
		} else {
			hunks = append(hunks, hunkRange{curStart, curEnd})
			curStart, curEnd = nextStart, nextEnd
		}
	}
	hunks = append(hunks, hunkRange{curStart, curEnd})

	var sb strings.Builder
	sb.WriteString("--- " + beforeLabel + "\n")
	sb.WriteString("+++ " + afterLabel + "\n")

	for _, h := range hunks {
		oldLine := 1
		newLine := 1
		for i := 0; i < h.start; i++ {
			switch ops[i].kind {
			case ' ':
				oldLine++
				newLine++
			case '-':
				oldLine++
			case '+':
				newLine++
			}
		}
		oldCount := 0
		newCount := 0
		for i := h.start; i < h.end; i++ {
			switch ops[i].kind {
			case ' ':
				oldCount++
				newCount++
			case '-':
				oldCount++
			case '+':
				newCount++
			}
		}
		if oldCount == 0 {
			oldLine = 0
		}
		if newCount == 0 {
			newLine = 0
		}
		sb.WriteString(fmt.Sprintf("@@ -%d,%d +%d,%d @@\n", oldLine, oldCount, newLine, newCount))
		for i := h.start; i < h.end; i++ {
			sb.WriteByte(ops[i].kind)
			sb.WriteString(ops[i].line)
			sb.WriteByte('\n')
		}
	}
	return sb.String()
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	s = strings.TrimSuffix(s, "\n")
	return strings.Split(s, "\n")
}

func lcsDiff(a, b []string) []diffOp {
	n, m := len(a), len(b)
	// Keep DP memory bounded for very large files (>1500 lines each).
	if n*m > 2_250_000 {
		ops := make([]diffOp, 0, n+m)
		for _, l := range a {
			ops = append(ops, diffOp{kind: '-', line: l})
		}
		for _, l := range b {
			ops = append(ops, diffOp{kind: '+', line: l})
		}
		return ops
	}

	dp := make([][]int, n+1)
	for i := range dp {
		dp[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				dp[i][j] = dp[i+1][j+1] + 1
			} else if dp[i+1][j] >= dp[i][j+1] {
				dp[i][j] = dp[i+1][j]
			} else {
				dp[i][j] = dp[i][j+1]
			}
		}
	}

	var ops []diffOp
	i, j := 0, 0
	for i < n && j < m {
		if a[i] == b[j] {
			ops = append(ops, diffOp{kind: ' ', line: a[i]})
			i++
			j++
		} else if dp[i+1][j] >= dp[i][j+1] {
			ops = append(ops, diffOp{kind: '-', line: a[i]})
			i++
		} else {
			ops = append(ops, diffOp{kind: '+', line: b[j]})
			j++
		}
	}
	for ; i < n; i++ {
		ops = append(ops, diffOp{kind: '-', line: a[i]})
	}
	for ; j < m; j++ {
		ops = append(ops, diffOp{kind: '+', line: b[j]})
	}
	return ops
}

func newTraceID() string {
	tok, err := crypto.GenerateRandomToken("trc_", 8)
	if err != nil {
		return fmt.Sprintf("trc_%d", time.Now().UnixNano())
	}
	return tok
}

func truncateStr(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}
