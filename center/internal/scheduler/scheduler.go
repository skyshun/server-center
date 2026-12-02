package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math"
	"math/rand/v2"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"

	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	"server-center/pkg/crypto"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

var (
	// ErrNoOnlineTargetNodes indicates no matching online node is available for execution.
	ErrNoOnlineTargetNodes = errors.New("scheduler: no matching online node available")
	// ErrNoActiveRuns indicates no active running execution was found to kill.
	ErrNoActiveRuns = errors.New("scheduler: no active cron execution found to kill")
)

const (
	defaultSyncBehindDebounce = 3 * time.Second
	defaultTriggerTimeoutSec  = 30
	defaultKillTimeoutSec     = 15
)

// CronParser matches Agent's seconds-capable parser (6-field seconds, 5-field standard, and descriptors).
var CronParser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// ParseSchedule parses and validates a seconds-capable cron expression.
func ParseSchedule(expr string) (cron.Schedule, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil, errors.New("cron_expr is required")
	}
	return CronParser.Parse(expr)
}

// ValidateJob normalizes defaults and validates all fields of a CronJob before persistence.
func ValidateJob(job *model.CronJob) error {
	if job == nil {
		return errors.New("cron job payload is required")
	}
	job.Name = strings.TrimSpace(job.Name)
	if job.Name == "" {
		return errors.New("name is required")
	}
	job.GroupName = strings.TrimSpace(job.GroupName)
	if job.GroupName == "" {
		job.GroupName = "default"
	}
	job.CronExpr = strings.TrimSpace(job.CronExpr)
	if _, err := ParseSchedule(job.CronExpr); err != nil {
		return fmt.Errorf("invalid cron_expr: %w", err)
	}
	job.Command = strings.TrimSpace(job.Command)
	if job.Command == "" {
		return errors.New("command (or HTTP URL) is required")
	}

	job.JobType = strings.ToUpper(strings.TrimSpace(job.JobType))
	if job.JobType == "" {
		// Auto-detect bare http:// or https:// URL as HTTP mode for convenience.
		if !strings.ContainsAny(job.Command, " \t\r\n") &&
			(strings.HasPrefix(strings.ToLower(job.Command), "http://") || strings.HasPrefix(strings.ToLower(job.Command), "https://")) {
			job.JobType = model.CronJobTypeHTTP
		} else {
			job.JobType = model.CronJobTypeShell
		}
	}
	switch job.JobType {
	case model.CronJobTypeShell:
		job.HTTPMethod = ""
		job.HTTPBody = ""
		job.HTTPHeaders = map[string]string{}
	case model.CronJobTypeHTTP:
		u, err := url.Parse(job.Command)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("invalid HTTP URL %q", job.Command)
		}
		method := strings.ToUpper(strings.TrimSpace(job.HTTPMethod))
		if method == "" {
			method = "GET"
		}
		switch method {
		case "GET", "POST", "PUT", "DELETE", "HEAD":
			job.HTTPMethod = method
		default:
			return fmt.Errorf("invalid http_method %q (allowed: GET, POST, PUT, DELETE, HEAD)", method)
		}
		if job.HTTPHeaders == nil {
			job.HTTPHeaders = map[string]string{}
		}
	default:
		return fmt.Errorf("invalid job_type %q (allowed: SHELL, HTTP)", job.JobType)
	}

	job.RouteStrategy = strings.ToUpper(strings.TrimSpace(job.RouteStrategy))
	if job.RouteStrategy == "" {
		job.RouteStrategy = model.CronRouteSpecified
	}
	switch job.RouteStrategy {
	case model.CronRouteSpecified, model.CronRouteRandom, model.CronRouteBroadcast:
	default:
		return fmt.Errorf("invalid route_strategy %q (allowed: SPECIFIED, RANDOM, BROADCAST)", job.RouteStrategy)
	}

	if job.RouteStrategy == model.CronRouteSpecified &&
		len(job.NodeSelector.NodeIDs) == 0 && len(job.NodeSelector.Labels) == 0 {
		return errors.New("SPECIFIED route_strategy requires node_selector.node_ids or node_selector.labels")
	}

	if job.NodeSelector.PickStrategy != "" {
		ps := strings.ToLower(strings.TrimSpace(job.NodeSelector.PickStrategy))
		switch ps {
		case model.CronPickLeastLoad, model.CronPickRandom:
			job.NodeSelector.PickStrategy = ps
		default:
			return fmt.Errorf("invalid pick_strategy %q (allowed: least_load, random)", job.NodeSelector.PickStrategy)
		}
	}

	job.ConcurrencyPolicy = strings.ToUpper(strings.TrimSpace(job.ConcurrencyPolicy))
	if job.ConcurrencyPolicy == "" {
		job.ConcurrencyPolicy = model.CronConcurrencySkip
	}
	switch job.ConcurrencyPolicy {
	case model.CronConcurrencySkip, model.CronConcurrencyParallel, model.CronConcurrencyReplace:
	default:
		return fmt.Errorf("invalid concurrency_policy %q (allowed: SKIP, PARALLEL, REPLACE)", job.ConcurrencyPolicy)
	}

	if job.TimeoutSec < 0 {
		job.TimeoutSec = 0
	} else if job.TimeoutSec == 0 {
		job.TimeoutSec = 300
	}
	if job.MaxRetries < 0 {
		job.MaxRetries = 0
	}
	if job.RetryIntervalSec < 0 {
		job.RetryIntervalSec = 10
	} else if job.RetryIntervalSec == 0 && job.MaxRetries > 0 {
		job.RetryIntervalSec = 10
	}

	if job.Env == nil {
		job.Env = map[string]string{}
	}
	if job.NodeSelector.NodeIDs == nil {
		job.NodeSelector.NodeIDs = []string{}
	}
	if job.NodeSelector.Labels == nil {
		job.NodeSelector.Labels = map[string]string{}
	}
	return nil
}

// MatchesNode evaluates whether a node satisfies a job's RouteStrategy and NodeSelector.
func MatchesNode(routeStrategy string, sel model.CronNodeSelector, node *model.Node) bool {
	if node == nil {
		return false
	}
	if node.Labels == nil && node.LabelsJSON != "" {
		node.Hydrate()
	}

	hasIDs := len(sel.NodeIDs) > 0
	hasLabels := len(sel.Labels) > 0
	if !hasIDs && !hasLabels {
		// Empty selector matches all nodes for BROADCAST / RANDOM, but matches none for SPECIFIED.
		return strings.EqualFold(routeStrategy, model.CronRouteBroadcast) ||
			strings.EqualFold(routeStrategy, model.CronRouteRandom)
	}

	if hasIDs && !slices.Contains(sel.NodeIDs, node.ID) {
		return false
	}
	for k, v := range sel.Labels {
		if node.Labels[k] != v {
			return false
		}
	}
	return true
}

// PickNode selects one candidate node for RANDOM routing using least_load (default) or random.
func PickNode(candidates []model.Node, pickStrategy string) (*model.Node, error) {
	ranked := rankCandidates(candidates, pickStrategy)
	if len(ranked) == 0 {
		return nil, ErrNoOnlineTargetNodes
	}
	chosen := ranked[0]
	return &chosen, nil
}

func rankCandidates(candidates []model.Node, pickStrategy string) []model.Node {
	if len(candidates) == 0 {
		return nil
	}
	out := make([]model.Node, len(candidates))
	copy(out, candidates)

	// Pre-shuffle so ties (or pure random mode) distribute uniformly across nodes.
	rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })

	if strings.EqualFold(strings.TrimSpace(pickStrategy), model.CronPickRandom) {
		return out
	}

	// Default: least_load (lowest normalized load1, preserving random tie order via SliceStable).
	slices.SortStableFunc(out, func(a, b model.Node) int {
		sa := nodeLoadScore(a)
		sb := nodeLoadScore(b)
		if math.Abs(sa-sb) < 1e-9 {
			return 0
		}
		if sa < sb {
			return -1
		}
		return 1
	})
	return out
}

func nodeLoadScore(n model.Node) float64 {
	if n.Metrics == nil {
		return 0
	}
	load := n.Metrics.Load1
	if load < 0 {
		load = 0
	}
	if n.OSInfo.CPUCores > 0 {
		return load / float64(n.OSInfo.CPUCores)
	}
	return load
}

// ToProtoSpec converts a Center model.CronJob into protobuf CronJobSpec for Agent execution.
func ToProtoSpec(job *model.CronJob) *scv1.CronJobSpec {
	if job == nil {
		return nil
	}
	envCopy := make(map[string]string, len(job.Env)+4)
	maps.Copy(envCopy, job.Env)
	if strings.EqualFold(job.JobType, model.CronJobTypeHTTP) {
		envCopy["__SC_JOB_TYPE"] = model.CronJobTypeHTTP
		method := strings.ToUpper(strings.TrimSpace(job.HTTPMethod))
		if method == "" {
			method = "GET"
		}
		envCopy["__SC_HTTP_METHOD"] = method
		if len(job.HTTPHeaders) > 0 {
			envCopy["__SC_HTTP_HEADERS"] = model.MarshalJSONString(job.HTTPHeaders, "{}")
		}
		if job.HTTPBody != "" {
			envCopy["__SC_HTTP_BODY"] = job.HTTPBody
		}
	}

	return &scv1.CronJobSpec{
		JobId:             job.ID,
		Name:              job.Name,
		CronExpr:          job.CronExpr,
		Command:           job.Command,
		WorkDir:           job.WorkDir,
		RunAsUser:         job.RunAsUser,
		Env:               envCopy,
		TimeoutSec:        job.TimeoutSec,
		MaxRetries:        job.MaxRetries,
		RetryIntervalSec:  job.RetryIntervalSec,
		ConcurrencyPolicy: protoConcurrencyPolicy(job.ConcurrencyPolicy),
		Enabled:           job.Enabled,
	}
}

func protoConcurrencyPolicy(p string) scv1.ConcurrencyPolicy {
	switch strings.ToUpper(strings.TrimSpace(p)) {
	case model.CronConcurrencyParallel:
		return scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_PARALLEL
	case model.CronConcurrencyReplace:
		return scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_REPLACE
	default:
		return scv1.ConcurrencyPolicy_CONCURRENCY_POLICY_SKIP
	}
}

// TriggeredRun describes a single pre-allocated run_uuid dispatched to a node.
type TriggeredRun struct {
	NodeID  string `json:"node_id"`
	RunUUID string `json:"run_uuid"`
}

// TriggerResult bundles the AsyncTask and pre-allocated run UUIDs for a manual trigger.
type TriggerResult struct {
	Task *model.AsyncTask `json:"task"`
	Runs []TriggeredRun   `json:"runs"`
}

type randomEntry struct {
	entryID  cron.EntryID
	cronExpr string
	version  uint64
}

// Scheduler coordinates distributed Cron routing on Control Center:
//   - Pushes monotonically versioned CronSyncSnapshots to online Agents for SPECIFIED / BROADCAST jobs.
//   - Runs a Center-side robfig/cron/v3 scheduler for RANDOM jobs, dynamically selecting an online
//     least-load/random node and dispatching COMMAND_ACTION_CRON_TRIGGER.
//   - Handles manual immediate triggers (TriggerJob) and remote process-group kills (KillRun).
type Scheduler struct {
	store    *store.Store
	sessions *session.Manager
	hub      *eventhub.Hub
	logger   *log.Logger

	cron *cron.Cron

	mu            sync.RWMutex
	started       bool
	baseCtx       context.Context
	baseCancel    context.CancelFunc
	randomEntries map[uint64]randomEntry
	syncCooldown  map[string]time.Time
}

// New creates a Center distributed Cron Scheduler.
func New(st *store.Store, sessMgr *session.Manager, hub *eventhub.Hub, logger *log.Logger) *Scheduler {
	if logger == nil {
		logger = log.Default()
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	c := cron.New(
		cron.WithParser(CronParser),
		cron.WithLocation(time.Local),
		cron.WithChain(cron.Recover(cron.PrintfLogger(logger))),
	)
	return &Scheduler{
		store:         st,
		sessions:      sessMgr,
		hub:           hub,
		logger:        logger,
		cron:          c,
		baseCtx:       baseCtx,
		baseCancel:    baseCancel,
		randomEntries: make(map[uint64]randomEntry),
		syncCooldown:  make(map[string]time.Time),
	}
}

// Start loads enabled RANDOM jobs into Center's scheduler and begins ticking.
func (s *Scheduler) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return nil
	}
	if s.baseCancel != nil {
		s.baseCancel()
	}
	s.baseCtx, s.baseCancel = context.WithCancel(ctx)
	s.started = true
	s.mu.Unlock()

	if err := s.Reload(ctx); err != nil {
		return err
	}
	s.cron.Start()
	s.logger.Printf("[scheduler] started Center Cron router (random_jobs=%d)", s.RandomScheduledCount())
	return nil
}

// Stop gracefully halts Center's RANDOM job scheduler.
func (s *Scheduler) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.baseCancel != nil {
		s.baseCancel()
	}
	stopCtx := s.cron.Stop()
	s.mu.Unlock()

	select {
	case <-stopCtx.Done():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RandomScheduledCount returns the number of enabled RANDOM jobs scheduled on Center.
func (s *Scheduler) RandomScheduledCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.randomEntries)
}

// Reload differentially reconciles Center's in-memory RANDOM job schedule against the database.
func (s *Scheduler) Reload(ctx context.Context) error {
	enabled := true
	jobs, err := s.store.ListCronJobs(ctx, store.CronJobFilter{
		RouteStrategy: model.CronRouteRandom,
		Enabled:       &enabled,
	})
	if err != nil {
		return fmt.Errorf("scheduler reload random jobs: %w", err)
	}

	desired := make(map[uint64]model.CronJob, len(jobs))
	for _, job := range jobs {
		desired[job.ID] = job
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for jobID, existing := range s.randomEntries {
		next, ok := desired[jobID]
		if !ok || existing.cronExpr != next.CronExpr || existing.version != next.Version {
			s.cron.Remove(existing.entryID)
			delete(s.randomEntries, jobID)
		}
	}

	for jobID, job := range desired {
		if _, kept := s.randomEntries[jobID]; kept {
			continue
		}
		sched, err := ParseSchedule(job.CronExpr)
		if err != nil {
			s.logger.Printf("[scheduler] skip RANDOM job %d (%s): invalid cron_expr %q: %v", jobID, job.Name, job.CronExpr, err)
			continue
		}
		jid := jobID
		entryID := s.cron.Schedule(sched, cron.FuncJob(func() {
			s.dispatchRandomTick(jid)
		}))
		s.randomEntries[jobID] = randomEntry{
			entryID:  entryID,
			cronExpr: job.CronExpr,
			version:  job.Version,
		}
	}
	return nil
}

// OnJobsChanged reloads RANDOM jobs, pushes updated CronSyncSnapshots to all online Agents,
// and broadcasts cron.jobs.updated over SSE.
func (s *Scheduler) OnJobsChanged(ctx context.Context) error {
	if err := s.Reload(ctx); err != nil {
		s.logger.Printf("[scheduler] reload random jobs after change failed: %v", err)
	}
	pushed := s.SyncAllOnlineNodes(ctx)
	ver, _ := s.store.GetGlobalCronVersion(ctx)
	if s.hub != nil {
		s.hub.Publish("cron.jobs.updated", map[string]any{
			"global_version": ver,
			"synced_nodes":   pushed,
		})
	}
	return nil
}

// BuildNodeSnapshot constructs the authoritative CronSyncSnapshot for nodeID,
// containing all enabled SPECIFIED and BROADCAST jobs whose selector matches nodeID.
func (s *Scheduler) BuildNodeSnapshot(ctx context.Context, nodeID string) (*scv1.CronSyncSnapshot, error) {
	node, err := s.store.GetNode(ctx, nodeID)
	if err != nil {
		return nil, fmt.Errorf("load node %s: %w", nodeID, err)
	}
	ver, err := s.store.GetGlobalCronVersion(ctx)
	if err != nil {
		return nil, fmt.Errorf("load global cron version: %w", err)
	}
	enabled := true
	jobs, err := s.store.ListCronJobs(ctx, store.CronJobFilter{Enabled: &enabled})
	if err != nil {
		return nil, fmt.Errorf("list enabled cron jobs: %w", err)
	}

	specs := make([]*scv1.CronJobSpec, 0)
	for i := range jobs {
		job := &jobs[i]
		// Only SPECIFIED and BROADCAST jobs are delegated to Agent's local autonomous bbolt scheduler.
		if job.RouteStrategy != model.CronRouteSpecified && job.RouteStrategy != model.CronRouteBroadcast {
			continue
		}
		if MatchesNode(job.RouteStrategy, job.NodeSelector, node) {
			specs = append(specs, ToProtoSpec(job))
		}
	}

	return &scv1.CronSyncSnapshot{
		Version: ver,
		Jobs:    specs,
	}, nil
}

// SyncNode builds and pushes the latest CronSyncSnapshot to an online Agent over ControlStream.
func (s *Scheduler) SyncNode(ctx context.Context, nodeID string) error {
	if !s.sessions.IsOnline(nodeID) {
		return fmt.Errorf("%w: %s", session.ErrNodeOffline, nodeID)
	}
	snap, err := s.BuildNodeSnapshot(ctx, nodeID)
	if err != nil {
		return err
	}
	return s.sessions.SendFrame(nodeID, &scv1.CenterControlFrame{
		TimestampMs: time.Now().UnixMilli(),
		Payload: &scv1.CenterControlFrame_CronSnapshot{
			CronSnapshot: snap,
		},
	})
}

// SyncNodeIfBehind pushes a fresh CronSyncSnapshot when an Agent's reported localCronVersion
// lags behind Center's global cron_version (with short per-node debounce).
func (s *Scheduler) SyncNodeIfBehind(ctx context.Context, nodeID string, localCronVersion uint64) {
	globalVer, err := s.store.GetGlobalCronVersion(ctx)
	if err != nil || globalVer == 0 || localCronVersion >= globalVer {
		return
	}

	now := time.Now()
	s.mu.Lock()
	if last, ok := s.syncCooldown[nodeID]; ok && now.Sub(last) < defaultSyncBehindDebounce {
		s.mu.Unlock()
		return
	}
	s.syncCooldown[nodeID] = now
	s.mu.Unlock()

	if err := s.SyncNode(ctx, nodeID); err != nil && !errors.Is(err, session.ErrNodeOffline) {
		s.logger.Printf("[scheduler] sync snapshot v%d to lagging node %s failed: %v", globalVer, nodeID, err)
	}
}

// SyncAllOnlineNodes pushes updated CronSyncSnapshots to every connected Agent.
func (s *Scheduler) SyncAllOnlineNodes(ctx context.Context) int {
	nodeIDs := s.sessions.OnlineNodeIDs()
	if len(nodeIDs) == 0 {
		return 0
	}

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		pushed int
	)
	for _, nid := range nodeIDs {
		nodeID := nid
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.SyncNode(ctx, nodeID); err != nil {
				if !errors.Is(err, session.ErrNodeOffline) {
					s.logger.Printf("[scheduler] push snapshot to node %s failed: %v", nodeID, err)
				}
				return
			}
			mu.Lock()
			pushed++
			mu.Unlock()
		}()
	}
	wg.Wait()
	return pushed
}

// dispatchRandomTick executes a Center-scheduled RANDOM job tick by picking an online
// least-load/random matching node and sending COMMAND_ACTION_CRON_TRIGGER.
func (s *Scheduler) dispatchRandomTick(jobID uint64) {
	ctx, cancel := context.WithTimeout(s.baseCtx, 15*time.Second)
	defer cancel()

	job, err := s.store.GetCronJob(ctx, jobID)
	if err != nil || !job.Enabled || job.RouteStrategy != model.CronRouteRandom {
		return
	}

	candidates, err := s.matchingOnlineNodes(ctx, job.RouteStrategy, job.NodeSelector)
	if err != nil {
		s.logger.Printf("[scheduler] RANDOM job %d list candidate nodes failed: %v", jobID, err)
		return
	}

	runUUID := uuid.NewString()
	nowMs := time.Now().UnixMilli()

	ranked := rankCandidates(candidates, job.NodeSelector.PickStrategy)
	if len(ranked) == 0 {
		failedRun := &model.CronJobRun{
			RunUUID:     runUUID,
			JobID:       job.ID,
			NodeID:      "",
			TriggerType: "SCHEDULED_RANDOM",
			Status:      "FAILED",
			ExitCode:    -1,
			StartedAtMs: nowMs,
			EndedAtMs:   nowMs,
			DurationMs:  0,
			ErrorMsg:    "no matching online node available for RANDOM route",
		}
		_ = s.store.UpsertCronRun(ctx, failedRun)
		if s.hub != nil {
			s.hub.Publish("cron.run.updated", failedRun)
		}
		return
	}

	spec := ToProtoSpec(job)
	var lastErr error
	for _, candidate := range ranked {
		cmdID, err := crypto.GenerateRandomToken("cmd_", 10)
		if err != nil {
			cmdID = "cmd_" + uuid.NewString()
		}
		req := &scv1.CommandRequest{
			CommandId:  cmdID,
			Action:     scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER,
			TimeoutSec: defaultTriggerTimeoutSec,
			Target: &scv1.CommandRequest_CronTarget{
				CronTarget: &scv1.CronTriggerTarget{
					JobId:       job.ID,
					RunUuid:     runUUID,
					TriggerType: "SCHEDULED_RANDOM",
					JobSpec:     spec,
				},
			},
		}
		if sendErr := s.sessions.SendCommand(candidate.ID, req); sendErr != nil {
			lastErr = sendErr
			continue
		}

		// Record initial RUNNING row immediately so UI shows dispatch before Agent replies.
		initRun := &model.CronJobRun{
			RunUUID:     runUUID,
			JobID:       job.ID,
			NodeID:      candidate.ID,
			TriggerType: "SCHEDULED_RANDOM",
			Status:      "RUNNING",
			StartedAtMs: nowMs,
		}
		_ = s.store.UpsertCronRun(ctx, initRun)
		if s.hub != nil {
			s.hub.Publish("cron.run.updated", initRun)
		}
		return
	}

	// All ranked online candidates failed to receive the frame.
	failedRun := &model.CronJobRun{
		RunUUID:     runUUID,
		JobID:       job.ID,
		NodeID:      ranked[0].ID,
		TriggerType: "SCHEDULED_RANDOM",
		Status:      "FAILED",
		ExitCode:    -1,
		StartedAtMs: nowMs,
		EndedAtMs:   time.Now().UnixMilli(),
		ErrorMsg:    fmt.Sprintf("dispatch RANDOM cron trigger failed: %v", lastErr),
	}
	_ = s.store.UpsertCronRun(ctx, failedRun)
	if s.hub != nil {
		s.hub.Publish("cron.run.updated", failedRun)
	}
}

// TriggerJob immediately triggers a CronJob manually on explicit nodeIDs or its routed online targets.
func (s *Scheduler) TriggerJob(ctx context.Context, jobID uint64, explicitNodeIDs []string, operatorID string) (*TriggerResult, error) {
	job, err := s.store.GetCronJob(ctx, jobID)
	if err != nil {
		return nil, err
	}

	var targetNodeIDs []string
	if len(explicitNodeIDs) > 0 {
		seen := make(map[string]struct{}, len(explicitNodeIDs))
		for _, id := range explicitNodeIDs {
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			if s.sessions.IsOnline(id) {
				targetNodeIDs = append(targetNodeIDs, id)
			}
		}
	} else {
		candidates, err := s.matchingOnlineNodes(ctx, job.RouteStrategy, job.NodeSelector)
		if err != nil {
			return nil, err
		}
		if job.RouteStrategy == model.CronRouteRandom {
			picked, err := PickNode(candidates, job.NodeSelector.PickStrategy)
			if err != nil {
				return nil, err
			}
			targetNodeIDs = []string{picked.ID}
		} else {
			for _, n := range candidates {
				targetNodeIDs = append(targetNodeIDs, n.ID)
			}
		}
	}

	if len(targetNodeIDs) == 0 {
		return nil, ErrNoOnlineTargetNodes
	}

	spec := ToProtoSpec(job)
	targets := make([]session.DispatchTarget, 0, len(targetNodeIDs))
	runs := make([]TriggeredRun, 0, len(targetNodeIDs))

	for _, nid := range targetNodeIDs {
		runUUID := uuid.NewString()
		runs = append(runs, TriggeredRun{NodeID: nid, RunUUID: runUUID})
		targets = append(targets, session.DispatchTarget{
			NodeID:     nid,
			TargetName: fmt.Sprintf("cron:%s#%d", job.Name, job.ID),
			Request: &scv1.CommandRequest{
				Action:     scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER,
				TimeoutSec: defaultTriggerTimeoutSec,
				Target: &scv1.CommandRequest_CronTarget{
					CronTarget: &scv1.CronTriggerTarget{
						JobId:       job.ID,
						RunUuid:     runUUID,
						TriggerType: "MANUAL",
						JobSpec:     spec,
					},
				},
			},
		})
	}

	title := fmt.Sprintf("手动触发定时任务 %s (#%d)", job.Name, job.ID)
	task, err := s.sessions.DispatchAsyncTask(ctx, "CRON_TRIGGER", title, operatorID, targets)
	if err != nil {
		return nil, err
	}
	return &TriggerResult{
		Task: task,
		Runs: runs,
	}, nil
}

// KillRun dispatches COMMAND_ACTION_CRON_KILL to terminate a running Cron execution
// either by specific runUUID or all active runs of jobID (optionally scoped to nodeID).
func (s *Scheduler) KillRun(ctx context.Context, runUUID string, jobID uint64, nodeID string, operatorID string) (*model.AsyncTask, error) {
	runUUID = strings.TrimSpace(runUUID)
	nodeID = strings.TrimSpace(nodeID)

	var targets []session.DispatchTarget
	title := "强杀运行中定时任务"

	if runUUID != "" {
		run, err := s.store.GetCronRunByUUID(ctx, runUUID)
		if err == nil {
			if nodeID == "" {
				nodeID = run.NodeID
			}
			if jobID == 0 {
				jobID = run.JobID
			}
		}
		if nodeID == "" {
			return nil, ErrNoActiveRuns
		}
		title = fmt.Sprintf("强杀定时任务实例 %s", runUUID)
		targets = append(targets, session.DispatchTarget{
			NodeID:     nodeID,
			TargetName: fmt.Sprintf("cron-run:%s", runUUID),
			Request: &scv1.CommandRequest{
				Action:     scv1.CommandAction_COMMAND_ACTION_CRON_KILL,
				TimeoutSec: defaultKillTimeoutSec,
				Target: &scv1.CommandRequest_CronTarget{
					CronTarget: &scv1.CronTriggerTarget{
						JobId:   jobID,
						RunUuid: runUUID,
					},
				},
			},
		})
	} else if jobID > 0 {
		running, err := s.store.ListRunningCronRuns(ctx, jobID)
		if err != nil {
			return nil, err
		}
		seenNode := make(map[string]struct{})
		for _, r := range running {
			if nodeID != "" && r.NodeID != nodeID {
				continue
			}
			if r.NodeID == "" {
				continue
			}
			if _, dup := seenNode[r.NodeID]; dup {
				continue
			}
			seenNode[r.NodeID] = struct{}{}
			targets = append(targets, session.DispatchTarget{
				NodeID:     r.NodeID,
				TargetName: fmt.Sprintf("cron-job:#%d", jobID),
				Request: &scv1.CommandRequest{
					Action:     scv1.CommandAction_COMMAND_ACTION_CRON_KILL,
					TimeoutSec: defaultKillTimeoutSec,
					Target: &scv1.CommandRequest_CronTarget{
						CronTarget: &scv1.CronTriggerTarget{
							JobId: jobID,
						},
					},
				},
			})
		}
		// Allow direct kill by jobID + explicit nodeID even if RUNNING record hasn't reached DB yet.
		if len(targets) == 0 && nodeID != "" {
			targets = append(targets, session.DispatchTarget{
				NodeID:     nodeID,
				TargetName: fmt.Sprintf("cron-job:#%d", jobID),
				Request: &scv1.CommandRequest{
					Action:     scv1.CommandAction_COMMAND_ACTION_CRON_KILL,
					TimeoutSec: defaultKillTimeoutSec,
					Target: &scv1.CommandRequest_CronTarget{
						CronTarget: &scv1.CronTriggerTarget{
							JobId: jobID,
						},
					},
				},
			})
		}
		title = fmt.Sprintf("强杀定时任务 #%d 运行中实例", jobID)
	}

	if len(targets) == 0 {
		return nil, ErrNoActiveRuns
	}
	return s.sessions.DispatchAsyncTask(ctx, "CRON_KILL", title, operatorID, targets)
}

func (s *Scheduler) matchingOnlineNodes(ctx context.Context, routeStrategy string, sel model.CronNodeSelector) ([]model.Node, error) {
	allNodes, err := s.store.ListNodes(ctx, "", "")
	if err != nil {
		return nil, err
	}
	matched := make([]model.Node, 0, len(allNodes))
	for i := range allNodes {
		n := allNodes[i]
		if !s.sessions.IsOnline(n.ID) {
			continue
		}
		if MatchesNode(routeStrategy, sel, &n) {
			matched = append(matched, n)
		}
	}
	return matched, nil
}
