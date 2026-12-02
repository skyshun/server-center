package cronrunner_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"server-center/agent/internal/boltstore"
	"server-center/agent/internal/client"
	"server-center/agent/internal/config"
	"server-center/agent/internal/cronrunner"
	"server-center/pkg/procgroup"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

func openTestStore(t *testing.T) *boltstore.Store {
	t.Helper()
	st, err := boltstore.Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatalf("open boltstore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func discardLogger() *log.Logger {
	return log.New(io.Discard, "", 0)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestParseSchedule(t *testing.T) {
	valid := []string{
		"*/1 * * * * *",
		"0 */5 * * * *",
		"*/5 * * * *",
		"@every 2s",
		"@hourly",
	}
	for _, expr := range valid {
		if _, err := cronrunner.ParseSchedule(expr); err != nil {
			t.Fatalf("expected valid cron expr %q, got error: %v", expr, err)
		}
	}

	invalid := []string{"", "* * *", "61 * * * * *", "not-a-cron"}
	for _, expr := range invalid {
		if _, err := cronrunner.ParseSchedule(expr); err == nil {
			t.Fatalf("expected error for invalid cron expr %q", expr)
		}
	}
}

func TestAutonomousBootAndSecondsTickOffline(t *testing.T) {
	store := openTestStore(t)

	// Persist a seconds-precision job in bbolt BEFORE starting Runner (simulating agent restart while Center is down).
	if err := store.SaveCronSnapshot(3, []*scv1.CronJobSpec{
		{
			JobId:             101,
			Name:              "offline-ticker",
			CronExpr:          "*/1 * * * * *",
			Command:           "echo offline-ok",
			ConcurrencyPolicy: scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_SKIP,
			Enabled:           true,
		},
	}); err != nil {
		t.Fatalf("SaveCronSnapshot: %v", err)
	}

	var execCount atomic.Int32
	runner, err := cronrunner.New(cronrunner.Options{
		Store:  store,
		Logger: discardLogger(),
		// Reporter deliberately nil to simulate offline autonomy.
		Executor: func(_ context.Context, opts procgroup.Options) (*procgroup.Result, error) {
			execCount.Add(1)
			return &procgroup.Result{
				ExitCode:   0,
				OutputTail: "ran:" + opts.Command,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("cronrunner.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer stopCancel()
		_ = runner.Stop(stopCtx)
	}()

	if runner.Version() != 3 || runner.ScheduledCount() != 1 {
		t.Fatalf("unexpected boot state: version=%d scheduled=%d", runner.Version(), runner.ScheduledCount())
	}

	waitUntil(t, 4*time.Second, func() bool {
		n, _ := store.CountPendingRuns()
		return n >= 1
	}, "at least 1 offline pending run persisted from seconds tick")

	runs, err := store.ListPendingRuns(10)
	if err != nil {
		t.Fatalf("ListPendingRuns: %v", err)
	}
	if len(runs) == 0 {
		t.Fatal("expected pending runs in bbolt")
	}
	rep := runs[0]
	if rep.GetJobId() != 101 || rep.GetStatus() != cronrunner.StatusSucceeded || rep.GetTriggerType() != cronrunner.TriggerOfflineSync {
		t.Fatalf("unexpected offline report: %+v", rep)
	}
	if !strings.Contains(rep.GetOutputTail(), "offline-ok") {
		t.Fatalf("unexpected output_tail: %q", rep.GetOutputTail())
	}
	if execCount.Load() < 1 {
		t.Fatalf("expected executor called >= 1, got %d", execCount.Load())
	}
}

func TestApplySnapshotLosslessHotReload(t *testing.T) {
	store := openTestStore(t)

	job1Started := make(chan struct{})
	job1Release := make(chan struct{})

	var mu sync.Mutex
	var reports []*scv1.CronExecutionReport

	runner, err := cronrunner.New(cronrunner.Options{
		Store:  store,
		Logger: discardLogger(),
		Reporter: func(rep *scv1.CronExecutionReport) error {
			mu.Lock()
			reports = append(reports, rep)
			mu.Unlock()
			return nil
		},
		Executor: func(ctx context.Context, opts procgroup.Options) (*procgroup.Result, error) {
			if opts.Command == "hold-job1" {
				close(job1Started)
				select {
				case <-job1Release:
					return &procgroup.Result{ExitCode: 0, OutputTail: "job1-done"}, nil
				case <-ctx.Done():
					return &procgroup.Result{ExitCode: -1, Killed: true}, nil
				}
			}
			return &procgroup.Result{ExitCode: 0, OutputTail: opts.Command}, nil
		},
	})
	if err != nil {
		t.Fatalf("cronrunner.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	defer func() { _ = runner.Stop(context.Background()) }()

	job1Spec := &scv1.CronJobSpec{
		JobId:             1,
		Name:              "long-job",
		CronExpr:          "0 0 1 * * *",
		Command:           "hold-job1",
		ConcurrencyPolicy: scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_SKIP,
		Enabled:           true,
	}

	// Snapshot v1: job 1 + job 2 enabled.
	if err := runner.ApplySnapshot(ctx, &scv1.CronSyncSnapshot{
		Version: 1,
		Jobs: []*scv1.CronJobSpec{
			job1Spec,
			{JobId: 2, Name: "job2", CronExpr: "0 0 2 * * *", Command: "echo v1", Enabled: true},
		},
	}); err != nil {
		t.Fatalf("ApplySnapshot v1: %v", err)
	}
	if runner.ScheduledCount() != 2 || runner.Version() != 1 {
		t.Fatalf("expected 2 scheduled jobs v1, got count=%d ver=%d", runner.ScheduledCount(), runner.Version())
	}

	// Trigger job 1 and wait until it is actively running.
	if _, err := runner.TriggerNow(job1Spec, "run-long-1", cronrunner.TriggerManual); err != nil {
		t.Fatalf("TriggerNow job1: %v", err)
	}
	<-job1Started
	if runner.ActiveRuns() != 1 {
		t.Fatalf("expected 1 active run, got %d", runner.ActiveRuns())
	}

	// Hot reload Snapshot v2 while job 1 is still running:
	// - job 1 unchanged
	// - job 2 disabled
	// - job 3 added
	// - job 4 has invalid cron_expr (must not block valid jobs)
	if err := runner.ApplySnapshot(ctx, &scv1.CronSyncSnapshot{
		Version: 2,
		Jobs: []*scv1.CronJobSpec{
			job1Spec,
			{JobId: 2, Name: "job2", CronExpr: "0 0 2 * * *", Command: "echo v2", Enabled: false},
			{JobId: 3, Name: "job3", CronExpr: "0 0 3 * * *", Command: "echo job3", Enabled: true},
			{JobId: 4, Name: "bad-expr", CronExpr: "invalid-expr", Command: "echo bad", Enabled: true},
		},
	}); err != nil {
		t.Fatalf("ApplySnapshot v2: %v", err)
	}

	// Verify persisted version in bbolt and scheduled count (job 1 + job 3 = 2).
	ver, persistedJobs, err := store.LoadCronSnapshot()
	if err != nil {
		t.Fatalf("LoadCronSnapshot: %v", err)
	}
	if ver != 2 || len(persistedJobs) != 4 {
		t.Fatalf("unexpected persisted snapshot: ver=%d len=%d", ver, len(persistedJobs))
	}
	if runner.Version() != 2 || runner.ScheduledCount() != 2 {
		t.Fatalf("unexpected hot-reload state: ver=%d scheduled=%d", runner.Version(), runner.ScheduledCount())
	}

	// Verify active job 1 was NOT interrupted by hot reload and finishes cleanly.
	if runner.ActiveRuns() != 1 {
		t.Fatalf("active run should remain running across hot reload, got %d", runner.ActiveRuns())
	}
	close(job1Release)

	waitUntil(t, 2*time.Second, func() bool {
		return runner.ActiveRuns() == 0
	}, "job1 completion after release")

	mu.Lock()
	defer mu.Unlock()
	foundSucceeded := false
	for _, rep := range reports {
		if rep.GetRunUuid() == "run-long-1" && rep.GetStatus() == cronrunner.StatusSucceeded {
			foundSucceeded = true
		}
	}
	if !foundSucceeded {
		t.Fatalf("expected run-long-1 SUCCEEDED report after lossless hot reload, got %+v", reports)
	}
}

func TestConcurrencyPolicies(t *testing.T) {
	t.Run("SKIP", func(t *testing.T) {
		store := openTestStore(t)
		started := make(chan struct{})
		release := make(chan struct{})
		var execCalls atomic.Int32

		var mu sync.Mutex
		var reports []*scv1.CronExecutionReport

		runner, _ := cronrunner.New(cronrunner.Options{
			Store:  store,
			Logger: discardLogger(),
			Reporter: func(rep *scv1.CronExecutionReport) error {
				mu.Lock()
				reports = append(reports, rep)
				mu.Unlock()
				return nil
			},
			Executor: func(_ context.Context, _ procgroup.Options) (*procgroup.Result, error) {
				if execCalls.Add(1) == 1 {
					close(started)
				}
				<-release
				return &procgroup.Result{ExitCode: 0}, nil
			},
		})
		_ = runner.Start(context.Background())
		defer func() { _ = runner.Stop(context.Background()) }()

		spec := &scv1.CronJobSpec{
			JobId:             10,
			Command:           "sleep",
			ConcurrencyPolicy: scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_SKIP,
		}
		st1, err := runner.TriggerNow(spec, "skip-1", cronrunner.TriggerScheduled)
		if err != nil || st1 != cronrunner.StatusRunning {
			t.Fatalf("first trigger failed: st=%s err=%v", st1, err)
		}
		<-started

		st2, err := runner.TriggerNow(spec, "skip-2", cronrunner.TriggerScheduled)
		if err != nil || st2 != cronrunner.StatusSkipped {
			t.Fatalf("second trigger should be SKIPPED, got st=%s err=%v", st2, err)
		}
		close(release)
		waitUntil(t, 2*time.Second, func() bool { return runner.ActiveRuns() == 0 }, "skip-1 finish")

		if execCalls.Load() != 1 {
			t.Fatalf("expected executor called once, got %d", execCalls.Load())
		}

		mu.Lock()
		defer mu.Unlock()
		var gotSkipped, gotSucceeded bool
		for _, rep := range reports {
			if rep.GetRunUuid() == "skip-2" && rep.GetStatus() == cronrunner.StatusSkipped {
				gotSkipped = true
			}
			if rep.GetRunUuid() == "skip-1" && rep.GetStatus() == cronrunner.StatusSucceeded {
				gotSucceeded = true
			}
		}
		if !gotSkipped || !gotSucceeded {
			t.Fatalf("expected skip-2=SKIPPED and skip-1=SUCCEEDED, got %+v", reports)
		}
	})

	t.Run("PARALLEL", func(t *testing.T) {
		store := openTestStore(t)
		bothStarted := make(chan struct{})
		release := make(chan struct{})
		var running atomic.Int32

		runner, _ := cronrunner.New(cronrunner.Options{
			Store:  store,
			Logger: discardLogger(),
			Reporter: func(_ *scv1.CronExecutionReport) error {
				return nil
			},
			Executor: func(_ context.Context, _ procgroup.Options) (*procgroup.Result, error) {
				if running.Add(1) == 2 {
					close(bothStarted)
				}
				<-release
				return &procgroup.Result{ExitCode: 0}, nil
			},
		})
		_ = runner.Start(context.Background())
		defer func() { _ = runner.Stop(context.Background()) }()

		spec := &scv1.CronJobSpec{
			JobId:             20,
			Command:           "parallel",
			ConcurrencyPolicy: scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_PARALLEL,
		}
		_, _ = runner.TriggerNow(spec, "par-1", cronrunner.TriggerScheduled)
		_, _ = runner.TriggerNow(spec, "par-2", cronrunner.TriggerScheduled)

		select {
		case <-bothStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("expected two concurrent executions under PARALLEL policy")
		}
		if runner.ActiveRuns() != 2 {
			t.Fatalf("expected ActiveRuns=2, got %d", runner.ActiveRuns())
		}
		close(release)
		waitUntil(t, 2*time.Second, func() bool { return runner.ActiveRuns() == 0 }, "parallel runs finish")
	})

	t.Run("REPLACE", func(t *testing.T) {
		store := openTestStore(t)
		firstStarted := make(chan struct{})
		var seq atomic.Int32

		var mu sync.Mutex
		var reports []*scv1.CronExecutionReport

		runner, _ := cronrunner.New(cronrunner.Options{
			Store:  store,
			Logger: discardLogger(),
			Reporter: func(rep *scv1.CronExecutionReport) error {
				mu.Lock()
				reports = append(reports, rep)
				mu.Unlock()
				return nil
			},
			Executor: func(ctx context.Context, _ procgroup.Options) (*procgroup.Result, error) {
				n := seq.Add(1)
				if n == 1 {
					close(firstStarted)
					<-ctx.Done()
					return &procgroup.Result{ExitCode: -1, Killed: true}, nil
				}
				return &procgroup.Result{ExitCode: 0, OutputTail: "replaced-ok"}, nil
			},
		})
		_ = runner.Start(context.Background())
		defer func() { _ = runner.Stop(context.Background()) }()

		spec := &scv1.CronJobSpec{
			JobId:             30,
			Command:           "replace",
			ConcurrencyPolicy: scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_REPLACE,
		}
		_, _ = runner.TriggerNow(spec, "rep-1", cronrunner.TriggerScheduled)
		<-firstStarted

		_, _ = runner.TriggerNow(spec, "rep-2", cronrunner.TriggerScheduled)
		waitUntil(t, 3*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			var killed1, ok2 bool
			for _, rep := range reports {
				if rep.GetRunUuid() == "rep-1" && rep.GetStatus() == cronrunner.StatusKilled {
					killed1 = true
				}
				if rep.GetRunUuid() == "rep-2" && rep.GetStatus() == cronrunner.StatusSucceeded {
					ok2 = true
				}
			}
			return killed1 && ok2 && runner.ActiveRuns() == 0
		}, "rep-1 KILLED and rep-2 SUCCEEDED")
	})
}

// TestHelperCronSleep acts as a self-contained sleeping child process for timeout & kill tests.
func TestHelperCronSleep(t *testing.T) {
	if os.Getenv("CRONRUNNER_HELPER_SLEEP") != "1" {
		return
	}
	time.Sleep(15 * time.Second)
}

func TestTimeoutKillsProcessTree(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve test executable: %v", err)
	}
	store := openTestStore(t)

	var mu sync.Mutex
	var terminal *scv1.CronExecutionReport

	runner, err := cronrunner.New(cronrunner.Options{
		Store:       store,
		Logger:      discardLogger(),
		GracePeriod: 150 * time.Millisecond,
		Reporter: func(rep *scv1.CronExecutionReport) error {
			if rep.GetStatus() != cronrunner.StatusRunning {
				mu.Lock()
				terminal = rep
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

	sleepCmd := fmt.Sprintf(`"%s" -test.run=^TestHelperCronSleep$`, exe)

	start := time.Now()
	_, err = runner.TriggerNow(&scv1.CronJobSpec{
		JobId:      40,
		Name:       "timeout-procgroup",
		Command:    sleepCmd,
		Env:        map[string]string{"CRONRUNNER_HELPER_SLEEP": "1"},
		TimeoutSec: 1,
	}, "timeout-run-1", cronrunner.TriggerManual)
	if err != nil {
		t.Fatalf("TriggerNow: %v", err)
	}

	waitUntil(t, 6*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return terminal != nil && runner.ActiveRuns() == 0
	}, "timeout terminal report")

	elapsed := time.Since(start)
	if elapsed > 6*time.Second {
		t.Fatalf("timeout kill took too long: %v", elapsed)
	}

	mu.Lock()
	defer mu.Unlock()
	if terminal.GetStatus() != cronrunner.StatusTimeout {
		t.Fatalf("expected TIMEOUT status, got %+v", terminal)
	}
	if terminal.GetExitCode() == 0 {
		t.Fatalf("expected non-zero exit code on timeout, got %+v", terminal)
	}
}

func TestRetryOnFailureAndKillDuringRetry(t *testing.T) {
	t.Run("RetryUntilSuccess", func(t *testing.T) {
		store := openTestStore(t)
		var attempts atomic.Int32

		var mu sync.Mutex
		var terminalReports []*scv1.CronExecutionReport

		runner, _ := cronrunner.New(cronrunner.Options{
			Store:                 store,
			Logger:                discardLogger(),
			RetryIntervalOverride: 30 * time.Millisecond,
			Reporter: func(rep *scv1.CronExecutionReport) error {
				if rep.GetStatus() != cronrunner.StatusRunning {
					mu.Lock()
					terminalReports = append(terminalReports, rep)
					mu.Unlock()
				}
				return nil
			},
			Executor: func(_ context.Context, _ procgroup.Options) (*procgroup.Result, error) {
				n := attempts.Add(1)
				if n <= 2 {
					return &procgroup.Result{ExitCode: int(n), OutputTail: fmt.Sprintf("fail-%d", n)}, nil
				}
				return &procgroup.Result{ExitCode: 0, OutputTail: "ok-on-3rd"}, nil
			},
		})
		_ = runner.Start(context.Background())
		defer func() { _ = runner.Stop(context.Background()) }()

		_, err := runner.TriggerNow(&scv1.CronJobSpec{
			JobId:            50,
			Command:          "flaky",
			MaxRetries:       2,
			RetryIntervalSec: 1,
		}, "retry-initial", cronrunner.TriggerManual)
		if err != nil {
			t.Fatalf("TriggerNow: %v", err)
		}

		waitUntil(t, 3*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(terminalReports) == 3 && runner.ActiveRuns() == 0
		}, "3 terminal reports across retries")

		mu.Lock()
		defer mu.Unlock()
		if terminalReports[0].GetStatus() != cronrunner.StatusFailed || terminalReports[0].GetTriggerType() != cronrunner.TriggerManual || terminalReports[0].GetRunUuid() != "retry-initial" {
			t.Fatalf("unexpected attempt 0 report: %+v", terminalReports[0])
		}
		if terminalReports[1].GetStatus() != cronrunner.StatusFailed || terminalReports[1].GetTriggerType() != cronrunner.TriggerRetry {
			t.Fatalf("unexpected attempt 1 report: %+v", terminalReports[1])
		}
		if terminalReports[2].GetStatus() != cronrunner.StatusSucceeded || terminalReports[2].GetTriggerType() != cronrunner.TriggerRetry {
			t.Fatalf("unexpected attempt 2 report: %+v", terminalReports[2])
		}
		seen := map[string]struct{}{}
		for _, r := range terminalReports {
			seen[r.GetRunUuid()] = struct{}{}
		}
		if len(seen) != 3 {
			t.Fatalf("expected 3 distinct run_uuids across attempts, got %d", len(seen))
		}
	})

	t.Run("KillCancelsPendingRetry", func(t *testing.T) {
		store := openTestStore(t)
		firstFailed := make(chan struct{})
		var attempts atomic.Int32

		runner, _ := cronrunner.New(cronrunner.Options{
			Store:                 store,
			Logger:                discardLogger(),
			RetryIntervalOverride: 5 * time.Second,
			Reporter:              func(_ *scv1.CronExecutionReport) error { return nil },
			Executor: func(_ context.Context, _ procgroup.Options) (*procgroup.Result, error) {
				if attempts.Add(1) == 1 {
					close(firstFailed)
				}
				return &procgroup.Result{ExitCode: 1}, nil
			},
		})
		_ = runner.Start(context.Background())
		defer func() { _ = runner.Stop(context.Background()) }()

		_, _ = runner.TriggerNow(&scv1.CronJobSpec{
			JobId:      51,
			Command:    "fail-once",
			MaxRetries: 3,
		}, "kill-retry-1", cronrunner.TriggerScheduled)

		<-firstFailed
		// Give goroutine a moment to enter retry sleep.
		time.Sleep(40 * time.Millisecond)

		killed, err := runner.KillRun(context.Background(), "", 51)
		if err != nil || killed != 1 {
			t.Fatalf("expected KillRun to cancel 1 run waiting for retry, got killed=%d err=%v", killed, err)
		}
		if attempts.Load() != 1 || runner.ActiveRuns() != 0 {
			t.Fatalf("expected no further retry attempts and 0 active runs, attempts=%d active=%d", attempts.Load(), runner.ActiveRuns())
		}
	})
}

func TestExecuteCommandTriggerAndKill(t *testing.T) {
	store := openTestStore(t)
	started := make(chan struct{})

	var mu sync.Mutex
	var reports []*scv1.CronExecutionReport

	runner, _ := cronrunner.New(cronrunner.Options{
		Store:       store,
		Logger:      discardLogger(),
		GracePeriod: 150 * time.Millisecond,
		Reporter: func(rep *scv1.CronExecutionReport) error {
			mu.Lock()
			reports = append(reports, rep)
			mu.Unlock()
			return nil
		},
		Executor: func(ctx context.Context, opts procgroup.Options) (*procgroup.Result, error) {
			if opts.Command == "block-me" {
				close(started)
				<-ctx.Done()
				return &procgroup.Result{ExitCode: -1, Killed: true}, nil
			}
			return &procgroup.Result{ExitCode: 0, OutputTail: "ran:" + opts.Command}, nil
		},
	})
	_ = runner.Start(context.Background())
	defer func() { _ = runner.Stop(context.Background()) }()

	// 1) Trigger a dynamic RANDOM job via job_spec (not in local snapshot) with pre-assigned run_uuid.
	res := runner.ExecuteCommand(context.Background(), &scv1.CommandRequest{
		CommandId: "cmd-trig-1",
		TaskId:    "task-1",
		Action:    scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER,
		Target: &scv1.CommandRequest_CronTarget{
			CronTarget: &scv1.CronTriggerTarget{
				JobId:       900,
				RunUuid:     "center-preassigned-uuid",
				TriggerType: cronrunner.TriggerScheduledRandom,
				JobSpec: &scv1.CronJobSpec{
					JobId:   900,
					Name:    "random-routed",
					Command: "block-me",
				},
			},
		},
	})
	if res.GetStatus() != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED || res.GetOutput() != "center-preassigned-uuid" {
		t.Fatalf("unexpected CRON_TRIGGER result: %+v", res)
	}

	<-started
	if runner.ActiveRuns() != 1 {
		t.Fatalf("expected ActiveRuns=1, got %d", runner.ActiveRuns())
	}

	// 2) Kill that specific run by run_uuid via COMMAND_ACTION_CRON_KILL.
	killRes := runner.ExecuteCommand(context.Background(), &scv1.CommandRequest{
		CommandId: "cmd-kill-1",
		TaskId:    "task-2",
		Action:    scv1.CommandAction_COMMAND_ACTION_CRON_KILL,
		Target: &scv1.CommandRequest_CronTarget{
			CronTarget: &scv1.CronTriggerTarget{
				JobId:   900,
				RunUuid: "center-preassigned-uuid",
			},
		},
	})
	if killRes.GetStatus() != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
		t.Fatalf("unexpected CRON_KILL result: %+v", killRes)
	}
	if runner.ActiveRuns() != 0 {
		t.Fatalf("expected ActiveRuns=0 after CRON_KILL, got %d", runner.ActiveRuns())
	}

	mu.Lock()
	defer mu.Unlock()
	foundKilled := false
	for _, rep := range reports {
		if rep.GetRunUuid() == "center-preassigned-uuid" && rep.GetStatus() == cronrunner.StatusKilled {
			foundKilled = true
		}
	}
	if !foundKilled {
		t.Fatalf("expected KILLED report for center-preassigned-uuid, got %+v", reports)
	}
}

// --- End-to-End Integration Test: Offline Spool + 100/batch Idempotent Sync + Live Snapshot/Reports ---

type mockCenterServer struct {
	scv1.UnimplementedNodeControlServiceServer
	scv1.UnimplementedNodeTelemetryServiceServer

	mu              sync.Mutex
	syncBatchSizes  []int
	archivedByUUID  map[string]*scv1.CronExecutionReport
	liveReports     []*scv1.CronExecutionReport
	appliedVersions []uint64
	heartbeats      []*scv1.HeartbeatPing
	snapshotToPush  *scv1.CronSyncSnapshot
	triggerToPush   *scv1.CommandRequest
	cmdResults      []*scv1.CommandResult
}

func newMockCenterServer() *mockCenterServer {
	return &mockCenterServer{
		archivedByUUID: make(map[string]*scv1.CronExecutionReport),
	}
}

func (m *mockCenterServer) RegisterNode(_ context.Context, _ *scv1.RegisterNodeRequest) (*scv1.RegisterNodeResponse, error) {
	return &scv1.RegisterNodeResponse{
		NodeId:            "node-test-cron",
		NodeSecret:        "sec-test",
		SessionJwt:        "jwt-test",
		HeartbeatSec:      1,
		MetricsSec:        60,
		CenterCronVersion: 5,
		ServerUnixMs:      time.Now().UnixMilli(),
	}, nil
}

func (m *mockCenterServer) ControlStream(stream scv1.NodeControlService_ControlStreamServer) error {
	pushed := false
	for {
		frame, err := stream.Recv()
		if err != nil {
			return err
		}
		switch p := frame.Payload.(type) {
		case *scv1.AgentControlFrame_Heartbeat:
			m.mu.Lock()
			m.heartbeats = append(m.heartbeats, p.Heartbeat)
			snap := m.snapshotToPush
			m.mu.Unlock()

			_ = stream.Send(&scv1.CenterControlFrame{
				TimestampMs: time.Now().UnixMilli(),
				Payload: &scv1.CenterControlFrame_HeartbeatPong{
					HeartbeatPong: &scv1.HeartbeatPong{
						Seq:          p.Heartbeat.GetSeq(),
						ServerUnixMs: time.Now().UnixMilli(),
					},
				},
			})

			if !pushed && snap != nil {
				pushed = true
				_ = stream.Send(&scv1.CenterControlFrame{
					TimestampMs: time.Now().UnixMilli(),
					Payload: &scv1.CenterControlFrame_CronSnapshot{
						CronSnapshot: snap,
					},
				})
			}

		case *scv1.AgentControlFrame_CronApplied:
			m.mu.Lock()
			m.appliedVersions = append(m.appliedVersions, p.CronApplied.GetVersion())
			trig := m.triggerToPush
			m.triggerToPush = nil
			m.mu.Unlock()

			if trig != nil {
				_ = stream.Send(&scv1.CenterControlFrame{
					TimestampMs: time.Now().UnixMilli(),
					Payload: &scv1.CenterControlFrame_CommandReq{
						CommandReq: trig,
					},
				})
			}

		case *scv1.AgentControlFrame_CronReport:
			m.mu.Lock()
			m.liveReports = append(m.liveReports, p.CronReport)
			m.archivedByUUID[p.CronReport.GetRunUuid()] = p.CronReport
			m.mu.Unlock()

		case *scv1.AgentControlFrame_CommandResult:
			m.mu.Lock()
			m.cmdResults = append(m.cmdResults, p.CommandResult)
			m.mu.Unlock()
		}
	}
}

func (m *mockCenterServer) ReportMetrics(stream scv1.NodeTelemetryService_ReportMetricsServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return stream.SendAndClose(&scv1.TelemetryAck{Ok: true})
		}
	}
}

func (m *mockCenterServer) PushLogStream(stream scv1.NodeTelemetryService_PushLogStreamServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return stream.SendAndClose(&scv1.TelemetryAck{Ok: true})
		}
	}
}

func (m *mockCenterServer) SyncOfflineCronRuns(_ context.Context, req *scv1.SyncOfflineCronRunsRequest) (*scv1.SyncOfflineCronRunsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncBatchSizes = append(m.syncBatchSizes, len(req.GetReports()))
	acked := make([]string, 0, len(req.GetReports()))
	for _, rep := range req.GetReports() {
		if rep == nil || rep.GetRunUuid() == "" {
			continue
		}
		// Idempotent upsert keyed by run_uuid.
		m.archivedByUUID[rep.GetRunUuid()] = rep
		acked = append(acked, rep.GetRunUuid())
	}
	return &scv1.SyncOfflineCronRunsResponse{AckedRunUuids: acked}, nil
}

func TestOfflineSpoolAndReconnectBatchSync100EndToEnd(t *testing.T) {
	store := openTestStore(t)

	// Phase 1: Agent is completely offline. Spool 235 pending runs (234 seeded + 1 executed live while disconnected).
	baseMs := time.Now().Add(-10 * time.Minute).UnixMilli()
	for i := 0; i < 234; i++ {
		if err := store.PutPendingRun(&scv1.CronExecutionReport{
			RunUuid:     fmt.Sprintf("offline-seed-%03d", i),
			JobId:       77,
			TriggerType: cronrunner.TriggerOfflineSync,
			Status:      cronrunner.StatusSucceeded,
			StartedAtMs: baseMs + int64(i*1000),
			EndedAtMs:   baseMs + int64(i*1000+50),
			ExitCode:    0,
		}); err != nil {
			t.Fatalf("PutPendingRun %d: %v", i, err)
		}
	}

	runner, err := cronrunner.New(cronrunner.Options{
		Store:  store,
		Logger: discardLogger(),
		Executor: func(_ context.Context, opts procgroup.Options) (*procgroup.Result, error) {
			return &procgroup.Result{ExitCode: 0, OutputTail: "ok:" + opts.Command}, nil
		},
	})
	if err != nil {
		t.Fatalf("cronrunner.New: %v", err)
	}

	cfg := config.Default()
	cfg.Center.BootstrapToken = "bt_test"
	cfg.Mock.Enabled = false
	cfg.Supervisor.Enabled = false

	lis := bufconn.Listen(1024 * 1024)
	defer lis.Close()

	centerSrv := newMockCenterServer()
	centerSrv.snapshotToPush = &scv1.CronSyncSnapshot{
		Version: 5,
		Jobs: []*scv1.CronJobSpec{
			{
				JobId:    500,
				Name:     "synced-job",
				CronExpr: "0 0 4 * * *",
				Command:  "echo online-job",
				Enabled:  true,
			},
		},
	}
	centerSrv.triggerToPush = &scv1.CommandRequest{
		CommandId: "cmd-live-trigger",
		TaskId:    "task-live-1",
		Action:    scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER,
		Target: &scv1.CommandRequest_CronTarget{
			CronTarget: &scv1.CronTriggerTarget{
				JobId:       500,
				RunUuid:     "live-online-run-1",
				TriggerType: cronrunner.TriggerManual,
			},
		},
	}

	agentClient, err := client.New(client.Options{
		Config:      cfg,
		Store:       store,
		CronHandler: runner,
		Logger:      discardLogger(),
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
		HeartbeatIntervalOverride: 100 * time.Millisecond,
		PongTimeout:               2 * time.Second,
		MetricsIntervalOverride:   10 * time.Second,
		OfflineSyncInterval:       200 * time.Millisecond,
		BackoffBase:               50 * time.Millisecond,
		BackoffMax:                100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	defer func() { _ = runner.Stop(context.Background()) }()

	// Execute one job while AgentClient has NOT connected yet -> SendCronReport returns ErrNotConnected -> spools to pending_runs!
	if _, err := runner.TriggerNow(&scv1.CronJobSpec{
		JobId:   77,
		Command: "echo offline-live",
	}, "offline-live-run", cronrunner.TriggerScheduled); err != nil {
		t.Fatalf("offline TriggerNow: %v", err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		n, _ := store.CountPendingRuns()
		return n == 235
	}, "235 pending runs spooled while offline")

	// Phase 2: Bring Control Center online and start AgentClient.
	grpcSrv := grpc.NewServer()
	scv1.RegisterNodeControlServiceServer(grpcSrv, centerSrv)
	scv1.RegisterNodeTelemetryServiceServer(grpcSrv, centerSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	clientDone := make(chan error, 1)
	go func() {
		clientDone <- agentClient.Run(ctx)
	}()

	// Verify all 235 offline runs synced in 100/batch, snapshot v5 applied, and live online trigger succeeded.
	waitUntil(t, 6*time.Second, func() bool {
		pending, _ := store.CountPendingRuns()
		centerSrv.mu.Lock()
		defer centerSrv.mu.Unlock()
		_, hasLive := centerSrv.archivedByUUID["live-online-run-1"]
		_, hasOfflineLive := centerSrv.archivedByUUID["offline-live-run"]
		return pending == 0 && len(centerSrv.archivedByUUID) == 236 && hasLive && hasOfflineLive && len(centerSrv.appliedVersions) >= 1
	}, "full offline batch sync (235) + snapshot v5 + live online run")

	centerSrv.mu.Lock()
	batches := append([]int(nil), centerSrv.syncBatchSizes...)
	applied := append([]uint64(nil), centerSrv.appliedVersions...)
	liveRep := centerSrv.archivedByUUID["live-online-run-1"]
	offlineLiveRep := centerSrv.archivedByUUID["offline-live-run"]
	centerSrv.mu.Unlock()

	if len(batches) != 3 || batches[0] != 100 || batches[1] != 100 || batches[2] != 35 {
		t.Fatalf("expected SyncOfflineCronRuns batches [100 100 35], got %v", batches)
	}
	if applied[0] != 5 || runner.Version() != 5 {
		t.Fatalf("expected applied snapshot v5, got applied=%v runnerVer=%d", applied, runner.Version())
	}
	if liveRep.GetStatus() != cronrunner.StatusSucceeded || liveRep.GetOutputTail() != "ok:echo online-job" {
		t.Fatalf("unexpected live report: %+v", liveRep)
	}
	if offlineLiveRep.GetTriggerType() != cronrunner.TriggerOfflineSync || offlineLiveRep.GetStatus() != cronrunner.StatusSucceeded {
		t.Fatalf("unexpected offline-live report: %+v", offlineLiveRep)
	}

	// Verify heartbeat reports updated LocalCronVersion == 5.
	waitUntil(t, 2*time.Second, func() bool {
		centerSrv.mu.Lock()
		defer centerSrv.mu.Unlock()
		for _, hb := range centerSrv.heartbeats {
			if hb.GetLocalCronVersion() == 5 {
				return true
			}
		}
		return false
	}, "heartbeat with local_cron_version=5")

	cancel()
	select {
	case err := <-clientDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected agentClient exit error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("agentClient did not stop promptly")
	}
}
