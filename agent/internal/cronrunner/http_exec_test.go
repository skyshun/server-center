package cronrunner_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"server-center/agent/internal/cronrunner"
	"server-center/pkg/procgroup"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPExecutionModesAndAutoDetect(t *testing.T) {
	store := openTestStore(t)

	var (
		mu      sync.Mutex
		reports []*scv1.CronExecutionReport
		lastReq *http.Request
		lastBdy string
	)

	mockHTTP := &http.Client{
		Transport: rtFunc(func(req *http.Request) (*http.Response, error) {
			var raw []byte
			if req.Body != nil {
				raw, _ = io.ReadAll(req.Body)
			}
			mu.Lock()
			lastReq = req
			lastBdy = string(raw)
			mu.Unlock()

			switch req.URL.Path {
			case "/api/expert/meta/dicts":
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     "200 OK",
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"code":0,"items":["a","b"]}`)),
				}, nil
			case "/api/post":
				return &http.Response{
					StatusCode: http.StatusCreated,
					Status:     "201 Created",
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"created":true}`)),
				}, nil
			case "/api/fail":
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Status:     "500 Internal Server Error",
					Header:     http.Header{"Content-Type": []string{"text/plain"}},
					Body:       io.NopCloser(strings.NewReader("upstream error")),
				}, nil
			case "/api/slow":
				<-req.Context().Done()
				return nil, req.Context().Err()
			default:
				return &http.Response{StatusCode: 404, Status: "404 Not Found", Body: io.NopCloser(strings.NewReader(""))}, nil
			}
		}),
	}

	runner, err := cronrunner.New(cronrunner.Options{
		Store:      store,
		Logger:     discardLogger(),
		HTTPClient: mockHTTP,
		Reporter: func(rep *scv1.CronExecutionReport) error {
			// Verify every report marshals cleanly with protobuf (valid UTF-8).
			if _, mErr := proto.Marshal(rep); mErr != nil {
				t.Errorf("proto.Marshal CronExecutionReport failed: %v", mErr)
			}
			if rep.GetStatus() != cronrunner.StatusRunning {
				mu.Lock()
				reports = append(reports, rep)
				mu.Unlock()
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("cronrunner.New: %v", err)
	}
	_ = runner.Start(context.Background())
	defer func() { _ = runner.Stop(context.Background()) }()

	findReport := func(runUUID string) *scv1.CronExecutionReport {
		mu.Lock()
		defer mu.Unlock()
		for _, r := range reports {
			if r.GetRunUuid() == runUUID {
				return r
			}
		}
		return nil
	}

	// 1) Bare URL auto-detection (no __SC_JOB_TYPE set -> auto HTTP GET!)
	_, _ = runner.TriggerNow(&scv1.CronJobSpec{
		JobId:      1001,
		Command:    "https://zcyp-expert.jxhr.com.cn/api/expert/meta/dicts",
		TimeoutSec: 5,
	}, "http-auto-1", cronrunner.TriggerManual)

	waitUntil(t, 2*time.Second, func() bool { return findReport("http-auto-1") != nil }, "bare URL HTTP GET report")
	rep1 := findReport("http-auto-1")
	if rep1.GetStatus() != cronrunner.StatusSucceeded || rep1.GetExitCode() != 0 || !strings.Contains(rep1.GetOutputTail(), `"items":["a","b"]`) {
		t.Fatalf("unexpected bare URL GET report: %+v", rep1)
	}

	// 2) Explicit HTTP POST with custom header & JSON body
	_, _ = runner.TriggerNow(&scv1.CronJobSpec{
		JobId:   1002,
		Command: "https://example.com/api/post",
		Env: map[string]string{
			cronrunner.EnvKeyJobType:     cronrunner.JobTypeHTTP,
			cronrunner.EnvKeyHTTPMethod:  "POST",
			cronrunner.EnvKeyHTTPHeaders: `{"X-Token":"abc123"}`,
			cronrunner.EnvKeyHTTPBody:    `{"sync":true}`,
		},
		TimeoutSec: 5,
	}, "http-post-2", cronrunner.TriggerManual)

	waitUntil(t, 2*time.Second, func() bool { return findReport("http-post-2") != nil }, "HTTP POST report")
	rep2 := findReport("http-post-2")
	mu.Lock()
	gotMethod := lastReq.Method
	gotHeader := lastReq.Header.Get("X-Token")
	gotCT := lastReq.Header.Get("Content-Type")
	gotBody := lastBdy
	mu.Unlock()
	if rep2.GetStatus() != cronrunner.StatusSucceeded || gotMethod != "POST" || gotHeader != "abc123" || !strings.Contains(gotCT, "application/json") || gotBody != `{"sync":true}` {
		t.Fatalf("unexpected POST execution: rep=%+v method=%s hdr=%s ct=%s body=%s", rep2, gotMethod, gotHeader, gotCT, gotBody)
	}

	// 3) Non-2xx HTTP status -> FAILED with exit_code=500
	_, _ = runner.TriggerNow(&scv1.CronJobSpec{
		JobId:   1003,
		Command: "https://example.com/api/fail",
		Env: map[string]string{
			cronrunner.EnvKeyJobType:    cronrunner.JobTypeHTTP,
			cronrunner.EnvKeyHTTPMethod: "GET",
		},
		TimeoutSec: 5,
	}, "http-fail-3", cronrunner.TriggerManual)

	waitUntil(t, 2*time.Second, func() bool { return findReport("http-fail-3") != nil }, "HTTP 500 report")
	rep3 := findReport("http-fail-3")
	if rep3.GetStatus() != cronrunner.StatusFailed || rep3.GetExitCode() != 500 || !strings.Contains(rep3.GetOutputTail(), "upstream error") {
		t.Fatalf("unexpected HTTP 500 report: %+v", rep3)
	}

	// 4) HTTP timeout -> TIMEOUT
	_, _ = runner.TriggerNow(&scv1.CronJobSpec{
		JobId:   1004,
		Command: "https://example.com/api/slow",
		Env: map[string]string{
			cronrunner.EnvKeyJobType:    cronrunner.JobTypeHTTP,
			cronrunner.EnvKeyHTTPMethod: "GET",
		},
		TimeoutSec: 1,
	}, "http-timeout-4", cronrunner.TriggerManual)

	waitUntil(t, 3*time.Second, func() bool { return findReport("http-timeout-4") != nil }, "HTTP timeout report")
	rep4 := findReport("http-timeout-4")
	if rep4.GetStatus() != cronrunner.StatusTimeout {
		t.Fatalf("expected TIMEOUT status for slow HTTP request, got %+v", rep4)
	}
}

func TestNonUTF8ShellOutputMarshalsCleanly(t *testing.T) {
	store := openTestStore(t)

	var (
		mu     sync.Mutex
		gotRep *scv1.CronExecutionReport
	)

	runner, _ := cronrunner.New(cronrunner.Options{
		Store:  store,
		Logger: discardLogger(),
		Reporter: func(rep *scv1.CronExecutionReport) error {
			if _, err := proto.Marshal(rep); err != nil {
				t.Errorf("proto.Marshal failed on sanitized report: %v", err)
				return err
			}
			if rep.GetStatus() != cronrunner.StatusRunning {
				mu.Lock()
				gotRep = rep
				mu.Unlock()
			}
			return nil
		},
		Executor: func(_ context.Context, _ procgroup.Options) (*procgroup.Result, error) {
			// Simulate raw GBK / invalid UTF-8 bytes from Chinese Windows cmd.exe.
			invalidGBK := string([]byte{0xB2, 0xBB, 0xCA, 0xC7, 0xC4, 0xDA, 0xB2, 0xBF, 0xC3, 0xFC, 0xC1, 0xEE})
			return &procgroup.Result{
				ExitCode:   1,
				OutputTail: invalidGBK,
			}, nil
		},
	})
	_ = runner.Start(context.Background())
	defer func() { _ = runner.Stop(context.Background()) }()

	_, _ = runner.TriggerNow(&scv1.CronJobSpec{
		JobId:   2001,
		Command: "bad_shell_command_gbk",
	}, "gbk-run-1", cronrunner.TriggerManual)

	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return gotRep != nil
	}, "sanitized non-UTF8 terminal report")

	mu.Lock()
	defer mu.Unlock()
	if gotRep.GetStatus() != cronrunner.StatusFailed || !utf8.ValidString(gotRep.GetOutputTail()) {
		t.Fatalf("expected FAILED report with valid UTF-8 output, got %+v", gotRep)
	}
}
