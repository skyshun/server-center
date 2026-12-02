package cronrunner

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"google.golang.org/protobuf/proto"

	"server-center/agent/internal/boltstore"
	"server-center/pkg/procgroup"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

const (
	// Trigger types aligned with protobuf & Center cron_job_runs schema.
	TriggerScheduled       = "SCHEDULED"
	TriggerManual          = "MANUAL"
	TriggerScheduledRandom = "SCHEDULED_RANDOM"
	TriggerRetry           = "RETRY"
	TriggerOfflineSync     = "OFFLINE_SYNC"

	// Execution statuses aligned with protobuf & Center cron_job_runs schema.
	StatusRunning   = "RUNNING"
	StatusSucceeded = "SUCCEEDED"
	StatusFailed    = "FAILED"
	StatusTimeout   = "TIMEOUT"
	StatusSkipped   = "SKIPPED"
	StatusKilled    = "KILLED"

	// DefaultRetryInterval is used when max_retries > 0 and retry_interval_sec <= 0.
	DefaultRetryInterval = 10 * time.Second
)

var (
	// ErrRunNotFound indicates no matching active cron execution was found to kill.
	ErrRunNotFound = errors.New("cronrunner: no active cron run found")
	// ErrRunnerStopped indicates the runner is stopped or shutting down.
	ErrRunnerStopped = errors.New("cronrunner: runner stopped")
)

// CronParser supports 6-field seconds-precision cron expressions (e.g. "0 */5 * * * *"),
// 5-field standard cron expressions, and descriptors (e.g. "@every 5s").
var CronParser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// ParseSchedule parses and validates a seconds-capable cron expression.
func ParseSchedule(expr string) (cron.Schedule, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil, errors.New("cronrunner: empty cron_expr")
	}
	return CronParser.Parse(expr)
}

// ExecutorFunc executes a command inside an isolated process group. Defaults to procgroup.Run.
type ExecutorFunc func(ctx context.Context, opts procgroup.Options) (*procgroup.Result, error)

// ReportFunc delivers a CronExecutionReport to Control Center over the live ControlStream.
// Returning a non-nil error indicates the agent is offline or the stream send failed,
// causing terminal reports to fall back to bbolt pending_runs.
type ReportFunc func(report *scv1.CronExecutionReport) error

// Options configures the local autonomous CronRunner.
type Options struct {
	Store                 *boltstore.Store
	Logger                *log.Logger
	Reporter              ReportFunc
	OnPendingQueued       func()
	Executor              ExecutorFunc
	HTTPClient            *http.Client
	GracePeriod           time.Duration
	MaxOutputBytes        int
	RetryIntervalOverride time.Duration
	Location              *time.Location
	NowFunc               func() time.Time
}

type scheduledEntry struct {
	entryID cron.EntryID
	spec    *scv1.CronJobSpec
}

type activeRun struct {
	jobID  uint64
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu         sync.Mutex
	runUUID    string
	killReason string
}

func (a *activeRun) getRunUUID() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.runUUID
}

func (a *activeRun) setRunUUID(id string) {
	a.mu.Lock()
	a.runUUID = id
	a.mu.Unlock()
}

func (a *activeRun) setKillReason(reason string) {
	a.mu.Lock()
	if a.killReason == "" {
		a.killReason = reason
	}
	a.mu.Unlock()
}

func (a *activeRun) getKillReason() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.killReason
}

// Runner is the Agent-side offline-autonomous seconds-precision Cron execution engine.
// It persists CronSyncSnapshot to bbolt, hot-reloads robfig/cron/v3 without disrupting
// in-flight runs, enforces SKIP/PARALLEL/REPLACE policies, kills timed-out/canceled
// process trees via pkg/procgroup (-pgid), retries failed runs, and spools offline
// execution reports into bbolt pending_runs for idempotent batch sync on reconnect.
type Runner struct {
	store                 *boltstore.Store
	logger                *log.Logger
	executor              ExecutorFunc
	httpClient            *http.Client
	gracePeriod           time.Duration
	maxOutputBytes        int
	retryIntervalOverride time.Duration
	nowFunc               func() time.Time

	scheduler *cron.Cron

	repMu           sync.RWMutex
	reporter        ReportFunc
	onPendingQueued func()

	mu           sync.RWMutex
	started      bool
	stopped      bool
	baseCtx      context.Context
	baseCancel   context.CancelFunc
	version      uint64
	specs        map[uint64]*scv1.CronJobSpec
	entries      map[uint64]scheduledEntry
	activeByUUID map[string]*activeRun
	activeByJob  map[uint64]map[*activeRun]struct{}

	wg sync.WaitGroup
}

// New creates a configured CronRunner. Call Start to load persisted snapshots and begin ticking.
func New(opts Options) (*Runner, error) {
	if opts.Store == nil {
		return nil, errors.New("cronrunner: boltstore is required")
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}
	execFn := opts.Executor
	if execFn == nil {
		execFn = procgroup.Run
	}
	grace := opts.GracePeriod
	if grace <= 0 {
		grace = procgroup.DefaultGracePeriod
	}
	maxOut := opts.MaxOutputBytes
	if maxOut <= 0 {
		maxOut = procgroup.DefaultMaxOutputBytes
	}
	loc := opts.Location
	if loc == nil {
		loc = time.Local
	}
	nowFn := opts.NowFunc
	if nowFn == nil {
		nowFn = time.Now
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	sched := cron.New(
		cron.WithParser(CronParser),
		cron.WithLocation(loc),
		cron.WithChain(cron.Recover(cron.PrintfLogger(logger))),
	)

	return &Runner{
		store:                 opts.Store,
		logger:                logger,
		executor:              execFn,
		httpClient:            opts.HTTPClient,
		gracePeriod:           grace,
		maxOutputBytes:        maxOut,
		retryIntervalOverride: opts.RetryIntervalOverride,
		nowFunc:               nowFn,
		scheduler:             sched,
		reporter:              opts.Reporter,
		onPendingQueued:       opts.OnPendingQueued,
		baseCtx:               baseCtx,
		baseCancel:            baseCancel,
		specs:                 make(map[uint64]*scv1.CronJobSpec),
		entries:               make(map[uint64]scheduledEntry),
		activeByUUID:          make(map[string]*activeRun),
		activeByJob:           make(map[uint64]map[*activeRun]struct{}),
	}, nil
}

// SetReporter updates the online CronExecutionReport sender (typically AgentClient.SendCronReport).
func (r *Runner) SetReporter(fn func(*scv1.CronExecutionReport) error) {
	r.repMu.Lock()
	r.reporter = fn
	r.repMu.Unlock()
}

// SetPendingNotifier updates the callback invoked whenever a report is persisted into pending_runs.
func (r *Runner) SetPendingNotifier(fn func()) {
	r.repMu.Lock()
	r.onPendingQueued = fn
	r.repMu.Unlock()
}

func (r *Runner) getReporter() ReportFunc {
	r.repMu.RLock()
	fn := r.reporter
	r.repMu.RUnlock()
	return fn
}

func (r *Runner) notifyPendingQueued() {
	r.repMu.RLock()
	fn := r.onPendingQueued
	r.repMu.RUnlock()
	if fn != nil {
		fn()
	}
}

// Start loads the latest CronSyncSnapshot persisted in bbolt and starts the local scheduler
// immediately, enabling full offline autonomy even before connecting to Control Center.
func (r *Runner) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	ver, jobs, err := r.store.LoadCronSnapshot()
	if err != nil {
		return fmt.Errorf("cronrunner load snapshot: %w", err)
	}

	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return nil
	}
	if r.stopped {
		r.mu.Unlock()
		return ErrRunnerStopped
	}
	if r.baseCancel != nil {
		r.baseCancel()
	}
	r.baseCtx, r.baseCancel = context.WithCancel(ctx)
	r.reloadJobsLocked(ver, jobs)
	r.started = true
	r.scheduler.Start()
	r.mu.Unlock()

	r.logger.Printf("[cronrunner] started autonomously (version=%d scheduled=%d total=%d)", ver, r.ScheduledCount(), len(jobs))
	return nil
}

// Stop halts the scheduler, terminates any active cron process groups cleanly, and waits for exit
// up to ctx deadline.
func (r *Runner) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return nil
	}
	r.stopped = true
	for _, ar := range r.activeByUUID {
		ar.setKillReason("killed by agent shutdown")
		ar.cancel()
	}
	if r.baseCancel != nil {
		r.baseCancel()
	}
	schedStopCtx := r.scheduler.Stop()
	r.mu.Unlock()

	done := make(chan struct{})
	go func() {
		<-schedStopCtx.Done()
		r.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ApplySnapshot atomically persists snap into bbolt and performs a lossless hot reload
// of the in-memory robfig/cron/v3 schedule table without disrupting active runs.
func (r *Runner) ApplySnapshot(_ context.Context, snap *scv1.CronSyncSnapshot) error {
	if snap == nil {
		return errors.New("cronrunner: nil CronSyncSnapshot")
	}
	if err := r.store.SaveCronSnapshot(snap.GetVersion(), snap.GetJobs()); err != nil {
		return fmt.Errorf("cronrunner persist snapshot v%d: %w", snap.GetVersion(), err)
	}

	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return ErrRunnerStopped
	}
	added, updated, removed, invalid := r.reloadJobsLocked(snap.GetVersion(), snap.GetJobs())
	r.mu.Unlock()

	r.logger.Printf(
		"[cronrunner] applied snapshot v%d (total=%d scheduled=%d added=%d updated=%d removed=%d invalid=%d)",
		snap.GetVersion(), len(snap.GetJobs()), r.ScheduledCount(), added, updated, removed, invalid,
	)
	return nil
}

// reloadJobsLocked performs differential hot-reload of scheduled cron entries.
// Unchanged enabled jobs keep their existing cron.EntryID untouched; active runs are unaffected.
func (r *Runner) reloadJobsLocked(version uint64, jobs []*scv1.CronJobSpec) (added, updated, removed, invalid int) {
	desired := make(map[uint64]*scv1.CronJobSpec, len(jobs))
	for _, job := range jobs {
		if job == nil || job.GetJobId() == 0 {
			continue
		}
		desired[job.GetJobId()] = proto.Clone(job).(*scv1.CronJobSpec)
	}

	// Remove entries that are deleted, disabled, or modified.
	modifiedIDs := make(map[uint64]struct{})
	for jobID, existing := range r.entries {
		next, ok := desired[jobID]
		if !ok || !next.GetEnabled() {
			r.scheduler.Remove(existing.entryID)
			delete(r.entries, jobID)
			removed++
			continue
		}
		if !proto.Equal(existing.spec, next) {
			r.scheduler.Remove(existing.entryID)
			delete(r.entries, jobID)
			modifiedIDs[jobID] = struct{}{}
		}
	}

	// Schedule newly added or modified enabled jobs.
	for jobID, spec := range desired {
		if !spec.GetEnabled() {
			continue
		}
		if _, kept := r.entries[jobID]; kept {
			continue
		}
		sched, err := ParseSchedule(spec.GetCronExpr())
		if err != nil {
			invalid++
			r.logger.Printf("[cronrunner] skip job %d (%s): invalid cron_expr %q: %v", jobID, spec.GetName(), spec.GetCronExpr(), err)
			continue
		}
		specCopy := proto.Clone(spec).(*scv1.CronJobSpec)
		entryID := r.scheduler.Schedule(sched, cron.FuncJob(func() {
			r.handleScheduledTick(specCopy)
		}))
		r.entries[jobID] = scheduledEntry{
			entryID: entryID,
			spec:    specCopy,
		}
		if _, wasMod := modifiedIDs[jobID]; wasMod {
			updated++
		} else {
			added++
		}
	}

	r.specs = desired
	r.version = version
	return added, updated, removed, invalid
}

// Version returns the latest applied CronSyncSnapshot version.
func (r *Runner) Version() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.version
}

// ScheduledCount returns the number of enabled cron jobs currently scheduled in robfig/cron.
func (r *Runner) ScheduledCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.entries)
}

// ActiveRuns returns the number of currently executing cron job instances (for HeartbeatPing).
func (r *Runner) ActiveRuns() int32 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return int32(len(r.activeByUUID))
}

// GetJobSpec returns a cloned CronJobSpec by job_id from the current snapshot, or nil if absent.
func (r *Runner) GetJobSpec(jobID uint64) *scv1.CronJobSpec {
	r.mu.RLock()
	spec := r.specs[jobID]
	r.mu.RUnlock()
	if spec == nil {
		return nil
	}
	return proto.Clone(spec).(*scv1.CronJobSpec)
}

// ListJobSpecs returns a sorted slice of cloned CronJobSpecs in the current snapshot.
func (r *Runner) ListJobSpecs() []*scv1.CronJobSpec {
	r.mu.RLock()
	out := make([]*scv1.CronJobSpec, 0, len(r.specs))
	for _, spec := range r.specs {
		out = append(out, proto.Clone(spec).(*scv1.CronJobSpec))
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].GetJobId() < out[j].GetJobId() })
	return out
}

// ExecuteCommand handles COMMAND_ACTION_CRON_TRIGGER and COMMAND_ACTION_CRON_KILL from ControlStream.
func (r *Runner) ExecuteCommand(ctx context.Context, req *scv1.CommandRequest) *scv1.CommandResult {
	if req == nil {
		return &scv1.CommandResult{
			Status:   scv1.CommandStatus_COMMAND_STATUS_FAILED,
			ExitCode: 1,
			Message:  "nil command request",
		}
	}

	switch req.GetAction() {
	case scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER:
		return r.execTriggerCommand(req)
	case scv1.CommandAction_COMMAND_ACTION_CRON_KILL:
		return r.execKillCommand(ctx, req)
	default:
		return &scv1.CommandResult{
			CommandId: req.GetCommandId(),
			TaskId:    req.GetTaskId(),
			Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
			ExitCode:  1,
			Message:   fmt.Sprintf("unsupported cron command action: %s", req.GetAction().String()),
		}
	}
}

func (r *Runner) execTriggerCommand(req *scv1.CommandRequest) *scv1.CommandResult {
	target := req.GetCronTarget()
	if target == nil {
		return &scv1.CommandResult{
			CommandId: req.GetCommandId(),
			TaskId:    req.GetTaskId(),
			Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
			ExitCode:  1,
			Message:   "missing cron_target payload",
		}
	}

	spec := target.GetJobSpec()
	if spec != nil {
		spec = proto.Clone(spec).(*scv1.CronJobSpec)
		if spec.JobId == 0 {
			spec.JobId = target.GetJobId()
		}
	} else {
		spec = r.GetJobSpec(target.GetJobId())
	}
	if spec == nil {
		return &scv1.CommandResult{
			CommandId: req.GetCommandId(),
			TaskId:    req.GetTaskId(),
			Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
			ExitCode:  1,
			Message:   fmt.Sprintf("cron job %d not found in local snapshot and job_spec not provided", target.GetJobId()),
		}
	}

	runUUID := strings.TrimSpace(target.GetRunUuid())
	if runUUID == "" {
		runUUID = uuid.NewString()
	}
	triggerType := strings.TrimSpace(target.GetTriggerType())
	if triggerType == "" {
		triggerType = TriggerManual
	}

	status, err := r.TriggerNow(spec, runUUID, triggerType)
	if err != nil {
		return &scv1.CommandResult{
			CommandId: req.GetCommandId(),
			TaskId:    req.GetTaskId(),
			Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
			ExitCode:  1,
			Message:   err.Error(),
		}
	}

	msg := fmt.Sprintf("triggered cron job %d (run_uuid=%s)", spec.GetJobId(), runUUID)
	if status == StatusSkipped {
		msg = fmt.Sprintf("cron job %d skipped by concurrency_policy=SKIP (run_uuid=%s)", spec.GetJobId(), runUUID)
	}
	return &scv1.CommandResult{
		CommandId: req.GetCommandId(),
		TaskId:    req.GetTaskId(),
		Status:    scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED,
		ExitCode:  0,
		Message:   msg,
		Output:    runUUID,
	}
}

func (r *Runner) execKillCommand(ctx context.Context, req *scv1.CommandRequest) *scv1.CommandResult {
	target := req.GetCronTarget()
	if target == nil {
		return &scv1.CommandResult{
			CommandId: req.GetCommandId(),
			TaskId:    req.GetTaskId(),
			Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
			ExitCode:  1,
			Message:   "missing cron_target payload",
		}
	}

	timeout := r.gracePeriod + 5*time.Second
	if req.GetTimeoutSec() > 0 {
		timeout = time.Duration(req.GetTimeoutSec()) * time.Second
	}
	killCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	killed, err := r.KillRun(killCtx, target.GetRunUuid(), target.GetJobId())
	if err != nil {
		st := scv1.CommandStatus_COMMAND_STATUS_FAILED
		if errors.Is(err, context.DeadlineExceeded) {
			st = scv1.CommandStatus_COMMAND_STATUS_TIMEOUT
		}
		return &scv1.CommandResult{
			CommandId: req.GetCommandId(),
			TaskId:    req.GetTaskId(),
			Status:    st,
			ExitCode:  1,
			Message:   err.Error(),
		}
	}

	return &scv1.CommandResult{
		CommandId: req.GetCommandId(),
		TaskId:    req.GetTaskId(),
		Status:    scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED,
		ExitCode:  0,
		Message:   fmt.Sprintf("killed %d active cron run(s)", killed),
	}
}

func (r *Runner) handleScheduledTick(spec *scv1.CronJobSpec) {
	_, _ = r.TriggerNow(spec, uuid.NewString(), TriggerScheduled)
}

// TriggerNow launches a cron job execution asynchronously according to its concurrency policy.
// It returns StatusSkipped if skipped under SKIP policy, or StatusRunning once accepted.
func (r *Runner) TriggerNow(spec *scv1.CronJobSpec, runUUID, triggerType string) (string, error) {
	if spec == nil {
		return "", errors.New("cronrunner: nil job spec")
	}
	if strings.TrimSpace(runUUID) == "" {
		runUUID = uuid.NewString()
	}
	if strings.TrimSpace(triggerType) == "" {
		triggerType = TriggerManual
	}

	specCopy := proto.Clone(spec).(*scv1.CronJobSpec)
	jobID := specCopy.GetJobId()
	policy := effectivePolicy(specCopy.GetConcurrencyPolicy())

	r.mu.Lock()
	if r.stopped || r.baseCtx.Err() != nil {
		r.mu.Unlock()
		return "", ErrRunnerStopped
	}

	switch policy {
	case scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_SKIP:
		if len(r.activeByJob[jobID]) > 0 {
			r.mu.Unlock()
			nowMs := r.nowFunc().UnixMilli()
			r.reportTerminal(&scv1.CronExecutionReport{
				RunUuid:     runUUID,
				JobId:       jobID,
				TriggerType: triggerType,
				Status:      StatusSkipped,
				StartedAtMs: nowMs,
				EndedAtMs:   nowMs,
				ExitCode:    0,
				ErrorMsg:    "skipped due to concurrency_policy=SKIP: previous run still active",
			})
			return StatusSkipped, nil
		}
		ar := r.newActiveRunLocked(jobID, runUUID)
		r.registerActiveLocked(ar)
		r.wg.Add(1)
		r.mu.Unlock()
		go r.executeWithRetries(ar, specCopy, triggerType)
		return StatusRunning, nil

	case scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_PARALLEL:
		ar := r.newActiveRunLocked(jobID, runUUID)
		r.registerActiveLocked(ar)
		r.wg.Add(1)
		r.mu.Unlock()
		go r.executeWithRetries(ar, specCopy, triggerType)
		return StatusRunning, nil

	case scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_REPLACE:
		// If nothing is currently running for this job, register immediately.
		if len(r.activeByJob[jobID]) == 0 {
			ar := r.newActiveRunLocked(jobID, runUUID)
			r.registerActiveLocked(ar)
			r.wg.Add(1)
			r.mu.Unlock()
			go r.executeWithRetries(ar, specCopy, triggerType)
			return StatusRunning, nil
		}
		// Immediately signal existing active runs to terminate; wait & register in goroutine.
		prev := r.snapshotActiveRunsLocked(jobID)
		for _, p := range prev {
			p.setKillReason("killed by concurrency_policy=REPLACE")
			p.cancel()
		}
		r.wg.Add(1)
		r.mu.Unlock()

		go func() {
			// Wait for canceled predecessor(s) and atomically take ownership of the job slot.
			ar := r.acquireReplaceSlot(jobID, runUUID, prev)
			if ar == nil {
				r.wg.Done()
				return
			}
			r.executeWithRetries(ar, specCopy, triggerType)
		}()
		return StatusRunning, nil

	default:
		r.mu.Unlock()
		return "", fmt.Errorf("cronrunner: unknown concurrency policy %v", policy)
	}
}

func (r *Runner) acquireReplaceSlot(jobID uint64, runUUID string, initialPrev []*activeRun) *activeRun {
	prev := initialPrev
	for {
		for _, p := range prev {
			select {
			case <-p.done:
			case <-r.baseCtx.Done():
				return nil
			}
		}

		r.mu.Lock()
		if r.stopped || r.baseCtx.Err() != nil {
			r.mu.Unlock()
			return nil
		}
		remaining := r.snapshotActiveRunsLocked(jobID)
		if len(remaining) == 0 {
			ar := r.newActiveRunLocked(jobID, runUUID)
			r.registerActiveLocked(ar)
			r.mu.Unlock()
			return ar
		}
		for _, p := range remaining {
			p.setKillReason("killed by concurrency_policy=REPLACE")
			p.cancel()
		}
		r.mu.Unlock()
		prev = remaining
	}
}

// KillRun cancels active cron execution(s) matched by runUUID (if non-empty) or by jobID,
// triggering two-stage process group termination (-pgid) and waiting until cleanup completes.
func (r *Runner) KillRun(ctx context.Context, runUUID string, jobID uint64) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runUUID = strings.TrimSpace(runUUID)

	r.mu.Lock()
	var targets []*activeRun
	if runUUID != "" {
		if ar, ok := r.activeByUUID[runUUID]; ok {
			targets = append(targets, ar)
		}
	} else if jobID > 0 {
		targets = r.snapshotActiveRunsLocked(jobID)
	}
	for _, ar := range targets {
		ar.setKillReason("killed by CRON_KILL command")
		ar.cancel()
	}
	r.mu.Unlock()

	if len(targets) == 0 {
		return 0, ErrRunNotFound
	}

	for _, ar := range targets {
		select {
		case <-ar.done:
		case <-ctx.Done():
			return len(targets), ctx.Err()
		}
	}
	return len(targets), nil
}

func (r *Runner) newActiveRunLocked(jobID uint64, runUUID string) *activeRun {
	runCtx, cancel := context.WithCancel(r.baseCtx)
	return &activeRun{
		jobID:   jobID,
		ctx:     runCtx,
		cancel:  cancel,
		done:    make(chan struct{}),
		runUUID: runUUID,
	}
}

func (r *Runner) registerActiveLocked(ar *activeRun) {
	r.activeByUUID[ar.getRunUUID()] = ar
	if r.activeByJob[ar.jobID] == nil {
		r.activeByJob[ar.jobID] = make(map[*activeRun]struct{})
	}
	r.activeByJob[ar.jobID][ar] = struct{}{}
}

func (r *Runner) unregisterActive(ar *activeRun) {
	r.mu.Lock()
	delete(r.activeByUUID, ar.getRunUUID())
	if set := r.activeByJob[ar.jobID]; set != nil {
		delete(set, ar)
		if len(set) == 0 {
			delete(r.activeByJob, ar.jobID)
		}
	}
	r.mu.Unlock()
}

func (r *Runner) rotateActiveUUID(ar *activeRun, newUUID string) {
	r.mu.Lock()
	oldUUID := ar.getRunUUID()
	delete(r.activeByUUID, oldUUID)
	ar.setRunUUID(newUUID)
	r.activeByUUID[newUUID] = ar
	r.mu.Unlock()
}

func (r *Runner) snapshotActiveRunsLocked(jobID uint64) []*activeRun {
	set := r.activeByJob[jobID]
	if len(set) == 0 {
		return nil
	}
	out := make([]*activeRun, 0, len(set))
	for ar := range set {
		out = append(out, ar)
	}
	return out
}

func (r *Runner) executeWithRetries(ar *activeRun, spec *scv1.CronJobSpec, initialTrigger string) {
	defer func() {
		ar.cancel()
		r.unregisterActive(ar)
		close(ar.done)
		r.wg.Done()
	}()

	maxRetries := int(spec.GetMaxRetries())
	if maxRetries < 0 {
		maxRetries = 0
	}

	retryInterval := DefaultRetryInterval
	if spec.GetRetryIntervalSec() > 0 {
		retryInterval = time.Duration(spec.GetRetryIntervalSec()) * time.Second
	}
	if r.retryIntervalOverride > 0 {
		retryInterval = r.retryIntervalOverride
	}

	triggerType := initialTrigger
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(retryInterval)
			select {
			case <-ar.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			r.rotateActiveUUID(ar, uuid.NewString())
			triggerType = TriggerRetry
		}

		rep := r.runSingleAttempt(ar, spec, triggerType)
		r.reportTerminal(rep)

		// Stop retrying if succeeded or explicitly killed/canceled.
		if rep.Status == StatusSucceeded || rep.Status == StatusKilled || ar.ctx.Err() != nil {
			return
		}
	}
}

func (r *Runner) runSingleAttempt(ar *activeRun, spec *scv1.CronJobSpec, triggerType string) *scv1.CronExecutionReport {
	runUUID := ar.getRunUUID()
	startedMs := r.nowFunc().UnixMilli()

	// Best-effort online RUNNING notification so Center UI tracks active runs and supports CRON_KILL.
	r.reportRunning(&scv1.CronExecutionReport{
		RunUuid:     runUUID,
		JobId:       spec.GetJobId(),
		TriggerType: triggerType,
		Status:      StatusRunning,
		StartedAtMs: startedMs,
	})

	cmd := strings.TrimSpace(spec.GetCommand())
	if cmd == "" {
		endedMs := r.nowFunc().UnixMilli()
		return &scv1.CronExecutionReport{
			RunUuid:     runUUID,
			JobId:       spec.GetJobId(),
			TriggerType: triggerType,
			Status:      StatusFailed,
			StartedAtMs: startedMs,
			EndedAtMs:   endedMs,
			ExitCode:    1,
			ErrorMsg:    "empty cron command",
		}
	}

	var timeout time.Duration
	if spec.GetTimeoutSec() > 0 {
		timeout = time.Duration(spec.GetTimeoutSec()) * time.Second
	}

	var (
		res     *procgroup.Result
		execErr error
		isHTTP  bool
	)
	if httpSpec, ok := detectHTTPJob(spec); ok {
		isHTTP = true
		res, execErr = r.executeHTTP(ar.ctx, httpSpec, timeout, r.maxOutputBytes)
	} else {
		res, execErr = r.executor(ar.ctx, procgroup.Options{
			Command:        cmd,
			WorkDir:        spec.GetWorkDir(),
			RunAsUser:      spec.GetRunAsUser(),
			Env:            stripInternalEnv(spec.GetEnv()),
			Timeout:        timeout,
			GracePeriod:    r.gracePeriod,
			MaxOutputBytes: r.maxOutputBytes,
		})
	}

	endedMs := r.nowFunc().UnixMilli()
	if endedMs < startedMs {
		endedMs = startedMs
	}

	rep := &scv1.CronExecutionReport{
		RunUuid:     runUUID,
		JobId:       spec.GetJobId(),
		TriggerType: triggerType,
		StartedAtMs: startedMs,
		EndedAtMs:   endedMs,
	}
	if res != nil {
		rep.ExitCode = int32(res.ExitCode)
		rep.OutputTail = res.OutputTail
	}

	switch {
	case res != nil && res.TimedOut:
		rep.Status = StatusTimeout
		if rep.ExitCode == 0 {
			rep.ExitCode = -1
		}
		if isHTTP {
			rep.ErrorMsg = fmt.Sprintf("HTTP request timed out after %ds", spec.GetTimeoutSec())
		} else {
			rep.ErrorMsg = fmt.Sprintf("execution timed out after %ds (process group terminated)", spec.GetTimeoutSec())
		}

	case ar.ctx.Err() != nil || (res != nil && res.Killed):
		rep.Status = StatusKilled
		if rep.ExitCode == 0 {
			rep.ExitCode = -1
		}
		reason := ar.getKillReason()
		if reason == "" {
			reason = "execution killed"
		}
		rep.ErrorMsg = reason

	case execErr != nil:
		rep.Status = StatusFailed
		if rep.ExitCode == 0 {
			rep.ExitCode = -1
		}
		rep.ErrorMsg = execErr.Error()

	case res != nil && res.ExitCode != 0:
		rep.Status = StatusFailed
		rep.ErrorMsg = fmt.Sprintf("process exited with code %d", res.ExitCode)

	default:
		rep.Status = StatusSucceeded
		rep.ExitCode = 0
	}

	// Protobuf string fields strictly require valid UTF-8; sanitize defensively so ControlStream/bbolt never fail marshaling.
	if !utf8.ValidString(rep.OutputTail) {
		rep.OutputTail = strings.ToValidUTF8(rep.OutputTail, "\uFFFD")
	}
	if !utf8.ValidString(rep.ErrorMsg) {
		rep.ErrorMsg = strings.ToValidUTF8(rep.ErrorMsg, "\uFFFD")
	}

	return rep
}

func (r *Runner) reportRunning(rep *scv1.CronExecutionReport) {
	reporter := r.getReporter()
	if reporter == nil || rep == nil {
		return
	}
	// Online RUNNING status is purely real-time; never persisted to offline pending_runs.
	_ = reporter(rep)
}

func (r *Runner) reportTerminal(rep *scv1.CronExecutionReport) {
	if rep == nil {
		return
	}
	if reporter := r.getReporter(); reporter != nil {
		if err := reporter(rep); err == nil {
			return
		}
	}

	// Offline or live send failed: persist into bbolt pending_runs for idempotent batch sync on reconnect.
	offlineRep := proto.Clone(rep).(*scv1.CronExecutionReport)
	if offlineRep.TriggerType == "" || offlineRep.TriggerType == TriggerScheduled {
		offlineRep.TriggerType = TriggerOfflineSync
	}
	if err := r.store.PutPendingRun(offlineRep); err != nil {
		r.logger.Printf("[cronrunner] persist offline pending run %s (job=%d) failed: %v", offlineRep.GetRunUuid(), offlineRep.GetJobId(), err)
		return
	}
	r.notifyPendingQueued()
}

func effectivePolicy(p scv1.ConcurrencyPolicy) scv1.ConcurrencyPolicy {
	switch p {
	case scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_PARALLEL,
		scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_REPLACE,
		scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_SKIP:
		return p
	default:
		// Safe default when unspecified.
		return scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_SKIP
	}
}
