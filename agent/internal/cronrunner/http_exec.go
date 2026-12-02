package cronrunner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"server-center/pkg/procgroup"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

// Internal metadata keys carried in CronJobSpec.Env to transport HTTP job parameters
// over Protobuf v1 without breaking wire compatibility.
const (
	EnvKeyJobType     = "__SC_JOB_TYPE"
	EnvKeyHTTPMethod  = "__SC_HTTP_METHOD"
	EnvKeyHTTPHeaders = "__SC_HTTP_HEADERS"
	EnvKeyHTTPBody    = "__SC_HTTP_BODY"

	JobTypeShell = "SHELL"
	JobTypeHTTP  = "HTTP"
)

type httpJobRequest struct {
	URL     string
	Method  string
	Headers map[string]string
	Body    string
}

// detectHTTPJob determines whether spec should execute via the built-in Go HTTP client.
// Triggers when:
//  1. spec.Env["__SC_JOB_TYPE"] == "HTTP", OR
//  2. spec.Command is a bare http:// or https:// URL without spaces (smart auto-detection).
func detectHTTPJob(spec *scv1.CronJobSpec) (*httpJobRequest, bool) {
	if spec == nil {
		return nil, false
	}
	cmd := strings.TrimSpace(spec.GetCommand())
	if cmd == "" {
		return nil, false
	}
	env := spec.GetEnv()
	if strings.EqualFold(strings.TrimSpace(env[EnvKeyJobType]), JobTypeHTTP) {
		method := strings.ToUpper(strings.TrimSpace(env[EnvKeyHTTPMethod]))
		if method == "" {
			method = http.MethodGet
		}
		headers := map[string]string{}
		if raw := strings.TrimSpace(env[EnvKeyHTTPHeaders]); raw != "" {
			_ = json.Unmarshal([]byte(raw), &headers)
		}
		return &httpJobRequest{
			URL:     cmd,
			Method:  method,
			Headers: headers,
			Body:    env[EnvKeyHTTPBody],
		}, true
	}

	// Smart auto-detection: bare single URL (e.g. "https://example.com/api/health") without spaces.
	if !strings.ContainsAny(cmd, " \t\r\n") &&
		(strings.HasPrefix(strings.ToLower(cmd), "http://") || strings.HasPrefix(strings.ToLower(cmd), "https://")) {
		if u, err := url.Parse(cmd); err == nil && u.Host != "" {
			return &httpJobRequest{
				URL:    cmd,
				Method: http.MethodGet,
			}, true
		}
	}
	return nil, false
}

// stripInternalEnv returns a copy of env without __SC_* internal control keys for Shell execution.
func stripInternalEnv(env map[string]string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	out := make(map[string]string, len(env))
	for k, v := range env {
		if strings.HasPrefix(k, "__SC_") {
			continue
		}
		out[k] = v
	}
	return out
}

func (r *Runner) executeHTTP(
	parentCtx context.Context,
	reqSpec *httpJobRequest,
	timeout time.Duration,
	maxOutputBytes int,
) (*procgroup.Result, error) {
	if maxOutputBytes <= 0 {
		maxOutputBytes = procgroup.DefaultMaxOutputBytes
	}

	runCtx := parentCtx
	var cancel context.CancelFunc
	if timeout > 0 {
		runCtx, cancel = context.WithTimeout(parentCtx, timeout)
		defer cancel()
	}

	var bodyReader io.Reader
	if reqSpec.Body != "" {
		bodyReader = strings.NewReader(reqSpec.Body)
	}

	httpReq, err := http.NewRequestWithContext(runCtx, reqSpec.Method, reqSpec.URL, bodyReader)
	if err != nil {
		return &procgroup.Result{ExitCode: -1}, fmt.Errorf("build http request: %w", err)
	}
	httpReq.Header.Set("User-Agent", "server-center-agent/1.0")
	hasContentType := false
	for k, v := range reqSpec.Headers {
		if strings.EqualFold(k, "Content-Type") {
			hasContentType = true
		}
		httpReq.Header.Set(k, v)
	}
	if !hasContentType && reqSpec.Body != "" && json.Valid([]byte(reqSpec.Body)) {
		httpReq.Header.Set("Content-Type", "application/json; charset=utf-8")
	}

	client := r.httpClient
	if client == nil {
		client = &http.Client{}
	}

	start := time.Now()
	resp, err := client.Do(httpReq)
	dur := time.Since(start)
	if err != nil {
		timedOut := errors.Is(runCtx.Err(), context.DeadlineExceeded) && (timeout > 0 || errors.Is(parentCtx.Err(), context.DeadlineExceeded))
		killed := !timedOut && runCtx.Err() != nil
		return &procgroup.Result{
			ExitCode: -1,
			TimedOut: timedOut,
			Killed:   killed,
			Duration: dur,
		}, err
	}
	defer resp.Body.Close()

	// Read up to maxOutputBytes + 1 byte to detect truncation safely without OOM.
	rawBody, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(maxOutputBytes)+1))
	truncated := len(rawBody) > maxOutputBytes
	if truncated {
		rawBody = rawBody[:maxOutputBytes]
	}

	bodyText := string(rawBody)
	if !utf8.ValidString(bodyText) {
		bodyText = strings.ToValidUTF8(bodyText, "\uFFFD")
	}

	var out strings.Builder
	fmt.Fprintf(&out, "HTTP %s %s\nStatus: %s (%dms)\n", reqSpec.Method, reqSpec.URL, resp.Status, dur.Milliseconds())
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		fmt.Fprintf(&out, "Content-Type: %s\n", ct)
	}
	out.WriteString("\n")
	if bodyText != "" {
		out.WriteString(bodyText)
		if truncated {
			out.WriteString("\n...[RESPONSE_TRUNCATED]")
		}
	} else {
		out.WriteString("(empty response body)")
	}

	outputTail := out.String()
	if len(outputTail) > maxOutputBytes {
		outputTail = outputTail[:maxOutputBytes]
		truncated = true
	}

	res := &procgroup.Result{
		OutputTail: strings.ToValidUTF8(outputTail, "\uFFFD"),
		Truncated:  truncated,
		Duration:   dur,
	}
	if readErr != nil {
		timedOut := errors.Is(runCtx.Err(), context.DeadlineExceeded)
		killed := !timedOut && runCtx.Err() != nil
		res.ExitCode = -1
		res.TimedOut = timedOut
		res.Killed = killed
		return res, readErr
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		res.ExitCode = 0
		return res, nil
	}
	res.ExitCode = resp.StatusCode
	return res, fmt.Errorf("HTTP %s %s returned status %s", reqSpec.Method, reqSpec.URL, resp.Status)
}
