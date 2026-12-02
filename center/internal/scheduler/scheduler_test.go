package scheduler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	"server-center/center/internal/auth"
	centercfg "server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/grpcserver"
	"server-center/center/internal/httpapi"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/scheduler"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

func discardLogger() *log.Logger {
	return log.New(io.Discard, "", 0)
}

func openCenterStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open("sqlite", filepath.Join(t.TempDir(), "center.db"))
	if err != nil {
		t.Fatalf("open center store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// fakeControlStream implements scv1.NodeControlService_ControlStreamServer in-memory for unit tests.
type fakeControlStream struct {
	ctx    context.Context
	mu     sync.Mutex
	frames []*scv1.CenterControlFrame
}

func (f *fakeControlStream) Send(frame *scv1.CenterControlFrame) error {
	f.mu.Lock()
	f.frames = append(f.frames, frame)
	f.mu.Unlock()
	return nil
}

func (f *fakeControlStream) Recv() (*scv1.AgentControlFrame, error) { return nil, io.EOF }
func (f *fakeControlStream) SetHeader(metadata.MD) error            { return nil }
func (f *fakeControlStream) SendHeader(metadata.MD) error           { return nil }
func (f *fakeControlStream) SetTrailer(metadata.MD)                 {}
func (f *fakeControlStream) Context() context.Context               { return f.ctx }
func (f *fakeControlStream) SendMsg(any) error                      { return nil }
func (f *fakeControlStream) RecvMsg(any) error                      { return nil }

func (f *fakeControlStream) sentFrames() []*scv1.CenterControlFrame {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*scv1.CenterControlFrame, len(f.frames))
	copy(out, f.frames)
	return out
}

func seedTestNode(t *testing.T, st *store.Store, id string, labels map[string]string, load1 float64, cores int32) {
	t.Helper()
	nowMs := time.Now().UnixMilli()
	node := &model.Node{
		ID:              id,
		Name:            id,
		Hostname:        id,
		PrimaryIP:       "127.0.0.1",
		IPAddrsJSON:     `["127.0.0.1"]`,
		LabelsJSON:      model.MarshalJSONString(labels, "{}"),
		OSInfoJSON:      model.MarshalJSONString(model.NodeOSInfo{OS: "linux", CPUCores: cores}, "{}"),
		DriversJSON:     `["mock"]`,
		AgentVersion:    "test",
		SecretHash:      "hash",
		Status:          model.NodeStatusOnline,
		LastHeartbeatAt: nowMs,
	}
	if err := st.UpsertNode(context.Background(), node); err != nil {
		t.Fatalf("UpsertNode %s: %v", id, err)
	}
	if err := st.UpdateNodeMetrics(context.Background(), id, model.NodeMetricsSnapshot{
		CollectedAtMs: nowMs,
		Load1:         load1,
	}); err != nil {
		t.Fatalf("UpdateNodeMetrics %s: %v", id, err)
	}
}

func TestValidateJobAndMatchesNode(t *testing.T) {
	// SPECIFIED without selector must fail.
	bad := &model.CronJob{
		Name:          "missing-selector",
		CronExpr:      "0 */5 * * * *",
		Command:       "echo hi",
		RouteStrategy: model.CronRouteSpecified,
	}
	if err := scheduler.ValidateJob(bad); err == nil {
		t.Fatal("expected error when SPECIFIED has empty node_selector")
	}

	// Valid BROADCAST with empty selector gets defaults normalized.
	good := &model.CronJob{
		Name:          "all-nodes",
		CronExpr:      "*/5 * * * * *",
		Command:       "echo ok",
		RouteStrategy: "broadcast",
	}
	if err := scheduler.ValidateJob(good); err != nil {
		t.Fatalf("expected valid job, got %v", err)
	}
	if good.RouteStrategy != model.CronRouteBroadcast || good.ConcurrencyPolicy != model.CronConcurrencySkip || good.TimeoutSec != 300 || good.JobType != model.CronJobTypeShell {
		t.Fatalf("unexpected defaults: %+v", good)
	}

	// Bare URL automatically infers HTTP GET mode and encodes metadata into ToProtoSpec.
	httpJob := &model.CronJob{
		ID:            99,
		Name:          "http-meta-dicts",
		CronExpr:      "0 */1 * * * *",
		Command:       "https://zcyp-expert.jxhr.com.cn/api/expert/meta/dicts",
		RouteStrategy: model.CronRouteBroadcast,
		HTTPHeaders:   map[string]string{"X-Test": "1"},
		Enabled:       true,
	}
	if err := scheduler.ValidateJob(httpJob); err != nil {
		t.Fatalf("expected bare URL valid as HTTP GET, got %v", err)
	}
	if httpJob.JobType != model.CronJobTypeHTTP || httpJob.HTTPMethod != "GET" {
		t.Fatalf("expected inferred HTTP GET, got type=%s method=%s", httpJob.JobType, httpJob.HTTPMethod)
	}
	spec := scheduler.ToProtoSpec(httpJob)
	if spec.GetEnv()["__SC_JOB_TYPE"] != "HTTP" || spec.GetEnv()["__SC_HTTP_METHOD"] != "GET" {
		t.Fatalf("expected HTTP metadata in proto spec env, got %+v", spec.GetEnv())
	}

	prodNode := &model.Node{ID: "n1", Labels: map[string]string{"env": "prod", "role": "worker"}}
	stagNode := &model.Node{ID: "n2", Labels: map[string]string{"env": "staging", "role": "worker"}}

	if !scheduler.MatchesNode(model.CronRouteBroadcast, model.CronNodeSelector{}, prodNode) {
		t.Fatal("BROADCAST with empty selector should match prodNode")
	}
	if scheduler.MatchesNode(model.CronRouteSpecified, model.CronNodeSelector{}, prodNode) {
		t.Fatal("SPECIFIED with empty selector must not match")
	}
	if !scheduler.MatchesNode(model.CronRouteSpecified, model.CronNodeSelector{NodeIDs: []string{"n1"}}, prodNode) {
		t.Fatal("SPECIFIED with NodeIDs should match n1")
	}
	if scheduler.MatchesNode(model.CronRouteSpecified, model.CronNodeSelector{NodeIDs: []string{"n1"}}, stagNode) {
		t.Fatal("SPECIFIED with NodeIDs=[n1] must not match n2")
	}
	if !scheduler.MatchesNode(model.CronRouteBroadcast, model.CronNodeSelector{Labels: map[string]string{"env": "prod"}}, prodNode) {
		t.Fatal("BROADCAST with env=prod should match prodNode")
	}
	if scheduler.MatchesNode(model.CronRouteBroadcast, model.CronNodeSelector{Labels: map[string]string{"env": "prod"}}, stagNode) {
		t.Fatal("BROADCAST with env=prod must not match stagNode")
	}
}

func TestPickNodeLeastLoadAndRandom(t *testing.T) {
	candidates := []model.Node{
		{ID: "busy", OSInfo: model.NodeOSInfo{CPUCores: 4}, Metrics: &model.NodeMetricsSnapshot{Load1: 8.0}}, // score 2.0
		{ID: "idle", OSInfo: model.NodeOSInfo{CPUCores: 4}, Metrics: &model.NodeMetricsSnapshot{Load1: 0.4}}, // score 0.1
		{ID: "mid", OSInfo: model.NodeOSInfo{CPUCores: 4}, Metrics: &model.NodeMetricsSnapshot{Load1: 2.0}},  // score 0.5
	}

	for i := 0; i < 10; i++ {
		picked, err := scheduler.PickNode(candidates, model.CronPickLeastLoad)
		if err != nil {
			t.Fatalf("PickNode least_load: %v", err)
		}
		if picked.ID != "idle" {
			t.Fatalf("expected least_load to pick idle, got %s", picked.ID)
		}
	}

	seen := map[string]bool{}
	for i := 0; i < 40; i++ {
		picked, err := scheduler.PickNode(candidates, model.CronPickRandom)
		if err != nil {
			t.Fatalf("PickNode random: %v", err)
		}
		seen[picked.ID] = true
	}
	if len(seen) < 2 {
		t.Fatalf("expected random pick strategy to distribute across candidates, saw %v", seen)
	}
}

func TestSnapshotVersionPushAndRouting(t *testing.T) {
	ctx := context.Background()
	st := openCenterStore(t)
	hub := eventhub.New(16)
	sessMgr := session.NewManager(st, hub, discardLogger())
	sched := scheduler.New(st, sessMgr, hub, discardLogger())

	seedTestNode(t, st, "node-prod-1", map[string]string{"env": "prod"}, 0.5, 4)
	seedTestNode(t, st, "node-staging-1", map[string]string{"env": "staging"}, 0.2, 4)

	prodStream := &fakeControlStream{ctx: ctx}
	stagStream := &fakeControlStream{ctx: ctx}
	sessMgr.Register("node-prod-1", prodStream, func() {})
	sessMgr.Register("node-staging-1", stagStream, func() {})

	// Job A: SPECIFIED -> node-prod-1 (ver 1)
	jobA := &model.CronJob{
		Name:          "job-spec-prod",
		CronExpr:      "0 */5 * * * *",
		Command:       "echo a",
		RouteStrategy: model.CronRouteSpecified,
		NodeSelector:  model.CronNodeSelector{NodeIDs: []string{"node-prod-1"}},
		Enabled:       true,
	}
	_ = scheduler.ValidateJob(jobA)
	v1, err := st.CreateCronJob(ctx, jobA)
	if err != nil || v1 != 1 {
		t.Fatalf("CreateCronJob A: ver=%d err=%v", v1, err)
	}

	// Job B: BROADCAST -> env=prod (ver 2)
	jobB := &model.CronJob{
		Name:          "job-bcast-prod",
		CronExpr:      "0 */10 * * * *",
		Command:       "echo b",
		RouteStrategy: model.CronRouteBroadcast,
		NodeSelector:  model.CronNodeSelector{Labels: map[string]string{"env": "prod"}},
		Enabled:       true,
	}
	_ = scheduler.ValidateJob(jobB)
	v2, _ := st.CreateCronJob(ctx, jobB)
	if v2 != 2 {
		t.Fatalf("expected v2=2, got %d", v2)
	}

	// Job C: BROADCAST -> all nodes (ver 3)
	jobC := &model.CronJob{
		Name:          "job-bcast-all",
		CronExpr:      "0 */15 * * * *",
		Command:       "echo c",
		RouteStrategy: model.CronRouteBroadcast,
		Enabled:       true,
	}
	_ = scheduler.ValidateJob(jobC)
	_, _ = st.CreateCronJob(ctx, jobC)

	// Job D: RANDOM -> env=prod (ver 4) — MUST NOT be pushed in Agent CronSyncSnapshot!
	jobD := &model.CronJob{
		Name:          "job-random-prod",
		CronExpr:      "0 */1 * * * *",
		Command:       "echo d",
		RouteStrategy: model.CronRouteRandom,
		NodeSelector:  model.CronNodeSelector{Labels: map[string]string{"env": "prod"}},
		Enabled:       true,
	}
	_ = scheduler.ValidateJob(jobD)
	v4, _ := st.CreateCronJob(ctx, jobD)
	if v4 != 4 {
		t.Fatalf("expected v4=4, got %d", v4)
	}

	if err := sched.OnJobsChanged(ctx); err != nil {
		t.Fatalf("OnJobsChanged: %v", err)
	}
	if sched.RandomScheduledCount() != 1 {
		t.Fatalf("expected 1 RANDOM job scheduled on Center, got %d", sched.RandomScheduledCount())
	}

	prodFrames := prodStream.sentFrames()
	stagFrames := stagStream.sentFrames()
	if len(prodFrames) != 1 || len(stagFrames) != 1 {
		t.Fatalf("expected 1 snapshot per node, got prod=%d stag=%d", len(prodFrames), len(stagFrames))
	}

	prodSnap := prodFrames[0].GetCronSnapshot()
	if prodSnap.GetVersion() != 4 || len(prodSnap.GetJobs()) != 3 {
		t.Fatalf("expected prod snapshot v4 with 3 jobs (A,B,C, excluding RANDOM D), got v%d len=%d", prodSnap.GetVersion(), len(prodSnap.GetJobs()))
	}
	for _, j := range prodSnap.GetJobs() {
		if j.GetJobId() == jobD.ID {
			t.Fatal("RANDOM job D must never be pushed into Agent local CronSyncSnapshot")
		}
	}

	stagSnap := stagFrames[0].GetCronSnapshot()
	if stagSnap.GetVersion() != 4 || len(stagSnap.GetJobs()) != 1 || stagSnap.GetJobs()[0].GetJobId() != jobC.ID {
		t.Fatalf("expected staging snapshot v4 with only job C, got v%d jobs=%+v", stagSnap.GetVersion(), stagSnap.GetJobs())
	}

	// Disable Job B (v5) and Delete Job A (v6) -> monotonic version increments and pushes updated snapshot!
	_, v5, err := st.SetCronJobEnabled(ctx, jobB.ID, false)
	if err != nil || v5 != 5 {
		t.Fatalf("SetCronJobEnabled: ver=%d err=%v", v5, err)
	}
	v6, err := st.DeleteCronJob(ctx, jobA.ID)
	if err != nil || v6 != 6 {
		t.Fatalf("DeleteCronJob: ver=%d err=%v", v6, err)
	}
	_ = sched.OnJobsChanged(ctx)

	prodFrames = prodStream.sentFrames()
	latestProd := prodFrames[len(prodFrames)-1].GetCronSnapshot()
	if latestProd.GetVersion() != 6 || len(latestProd.GetJobs()) != 1 || latestProd.GetJobs()[0].GetJobId() != jobC.ID {
		t.Fatalf("expected prod latest snapshot v6 with only job C, got v%d jobs=%+v", latestProd.GetVersion(), latestProd.GetJobs())
	}
}

func TestRandomJobDynamicTickAndLeastLoadRouting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st := openCenterStore(t)
	hub := eventhub.New(16)
	sessMgr := session.NewManager(st, hub, discardLogger())
	sched := scheduler.New(st, sessMgr, hub, discardLogger())

	seedTestNode(t, st, "node-busy", map[string]string{"pool": "workers"}, 9.5, 4)
	seedTestNode(t, st, "node-idle", map[string]string{"pool": "workers"}, 0.1, 4)

	busyStream := &fakeControlStream{ctx: ctx}
	idleStream := &fakeControlStream{ctx: ctx}
	sessMgr.Register("node-busy", busyStream, func() {})
	sessMgr.Register("node-idle", idleStream, func() {})

	job := &model.CronJob{
		Name:          "random-second-job",
		CronExpr:      "*/1 * * * * *",
		Command:       "echo random-tick",
		RouteStrategy: model.CronRouteRandom,
		NodeSelector: model.CronNodeSelector{
			Labels:       map[string]string{"pool": "workers"},
			PickStrategy: model.CronPickLeastLoad,
		},
		Enabled: true,
	}
	_ = scheduler.ValidateJob(job)
	if _, err := st.CreateCronJob(ctx, job); err != nil {
		t.Fatalf("CreateCronJob: %v", err)
	}

	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer func() { _ = sched.Stop(context.Background()) }()

	waitUntil(t, 4*time.Second, func() bool {
		return len(idleStream.sentFrames()) >= 1
	}, "RANDOM job tick dispatched to node-idle")

	if len(busyStream.sentFrames()) != 0 {
		t.Fatalf("expected node-busy to receive 0 frames under least_load, got %d", len(busyStream.sentFrames()))
	}

	req := idleStream.sentFrames()[0].GetCommandReq()
	if req == nil || req.GetAction() != scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER {
		t.Fatalf("expected COMMAND_ACTION_CRON_TRIGGER, got %+v", req)
	}
	ct := req.GetCronTarget()
	if ct.GetJobId() != job.ID || ct.GetTriggerType() != "SCHEDULED_RANDOM" || ct.GetRunUuid() == "" || ct.GetJobSpec() == nil {
		t.Fatalf("unexpected CronTriggerTarget: %+v", ct)
	}

	run, err := st.GetCronRunByUUID(ctx, ct.GetRunUuid())
	if err != nil {
		t.Fatalf("expected initial CronJobRun archived for run_uuid %s: %v", ct.GetRunUuid(), err)
	}
	if run.NodeID != "node-idle" || run.TriggerType != "SCHEDULED_RANDOM" {
		t.Fatalf("unexpected archived run: %+v", run)
	}
}

func TestEndToEndCenterSchedulerHTTPAndGRPC(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1) Boot full Control Center stack (Store + Auth + Hub + Sessions + LogBroker + Scheduler + gRPC + HTTP API).
	cfg := centercfg.Default()
	st := openCenterStore(t)
	if err := st.SeedDefaults(ctx, "admin", "admin123", "bt_e2e_cron"); err != nil {
		t.Fatalf("SeedDefaults: %v", err)
	}
	authMgr := auth.NewManager(cfg.Auth.JWTSecret, time.Hour)
	hub := eventhub.New(64)
	sessMgr := session.NewManager(st, hub, discardLogger())
	broker := logbroker.New(sessMgr, 32)
	sched := scheduler.New(st, sessMgr, hub, discardLogger())
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer func() { _ = sched.Stop(context.Background()) }()

	grpcImpl := grpcserver.New(cfg, st, authMgr, sessMgr, hub, broker, discardLogger())
	grpcImpl.SetCronSyncer(sched)

	lis := bufconn.Listen(1024 * 1024)
	defer lis.Close()
	grpcSrv := grpc.NewServer()
	scv1.RegisterNodeControlServiceServer(grpcSrv, grpcImpl)
	scv1.RegisterNodeTelemetryServiceServer(grpcSrv, grpcImpl)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	router := httpapi.NewRouter(httpapi.Dependencies{
		Config:    cfg,
		Store:     st,
		Auth:      authMgr,
		Sessions:  sessMgr,
		Hub:       hub,
		LogBroker: broker,
		Scheduler: sched,
	})

	// 2) Connect a gRPC Agent stub over bufconn that handles CronSyncSnapshot, CRON_TRIGGER, and CRON_KILL.
	conn, err := grpc.NewClient("passthrough:///center-cron-test",
		grpc.WithContextDialer(func(dialCtx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(dialCtx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	ctrlClient := scv1.NewNodeControlServiceClient(conn)
	teleClient := scv1.NewNodeTelemetryServiceClient(conn)

	regResp, err := ctrlClient.RegisterNode(ctx, &scv1.RegisterNodeRequest{
		BootstrapToken: "bt_e2e_cron",
		Labels:         map[string]string{"env": "prod", "tier": "cron"},
		HostInfo: &scv1.HostInfo{
			Hostname: "cron-agent-1",
			Os:       "linux",
			Arch:     "amd64",
			CpuCores: 4,
		},
	})
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	nodeID := regResp.GetNodeId()
	authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+regResp.GetSessionJwt()))

	stream, err := ctrlClient.ControlStream(authCtx)
	if err != nil {
		t.Fatalf("ControlStream: %v", err)
	}

	var (
		agentMu         sync.Mutex
		appliedVersion  uint64
		appliedJobCount int32
		streamSendMu    sync.Mutex
	)
	sendAgentFrame := func(f *scv1.AgentControlFrame) {
		streamSendMu.Lock()
		defer streamSendMu.Unlock()
		_ = stream.Send(f)
	}

	go func() {
		for {
			frame, rErr := stream.Recv()
			if rErr != nil {
				return
			}
			switch p := frame.Payload.(type) {
			case *scv1.CenterControlFrame_CronSnapshot:
				snap := p.CronSnapshot
				agentMu.Lock()
				appliedVersion = snap.GetVersion()
				appliedJobCount = int32(len(snap.GetJobs()))
				agentMu.Unlock()
				sendAgentFrame(&scv1.AgentControlFrame{
					Payload: &scv1.AgentControlFrame_CronApplied{
						CronApplied: &scv1.CronSyncApplied{
							Version:   snap.GetVersion(),
							JobsCount: int32(len(snap.GetJobs())),
						},
					},
				})

			case *scv1.CenterControlFrame_CommandReq:
				req := p.CommandReq
				sendAgentFrame(&scv1.AgentControlFrame{
					Payload: &scv1.AgentControlFrame_CommandAck{
						CommandAck: &scv1.CommandAck{
							CommandId: req.GetCommandId(),
							Status:    scv1.CommandStatus_COMMAND_STATUS_RUNNING,
						},
					},
				})
				ct := req.GetCronTarget()
				nowMs := time.Now().UnixMilli()
				switch req.GetAction() {
				case scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER:
					sendAgentFrame(&scv1.AgentControlFrame{
						Payload: &scv1.AgentControlFrame_CronReport{
							CronReport: &scv1.CronExecutionReport{
								RunUuid:     ct.GetRunUuid(),
								JobId:       ct.GetJobId(),
								TriggerType: ct.GetTriggerType(),
								Status:      "RUNNING",
								StartedAtMs: nowMs,
							},
						},
					})
					// Fast echo job completes immediately; "sleep-forever" stays RUNNING until CRON_KILL.
					if !strings.Contains(ct.GetJobSpec().GetCommand(), "sleep-forever") {
						sendAgentFrame(&scv1.AgentControlFrame{
							Payload: &scv1.AgentControlFrame_CronReport{
								CronReport: &scv1.CronExecutionReport{
									RunUuid:     ct.GetRunUuid(),
									JobId:       ct.GetJobId(),
									TriggerType: ct.GetTriggerType(),
									Status:      "SUCCEEDED",
									StartedAtMs: nowMs,
									EndedAtMs:   nowMs + 42,
									ExitCode:    0,
									OutputTail:  "center-cron-e2e-ok",
								},
							},
						})
					}
					sendAgentFrame(&scv1.AgentControlFrame{
						Payload: &scv1.AgentControlFrame_CommandResult{
							CommandResult: &scv1.CommandResult{
								CommandId: req.GetCommandId(),
								TaskId:    req.GetTaskId(),
								Status:    scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED,
								Output:    ct.GetRunUuid(),
							},
						},
					})

				case scv1.CommandAction_COMMAND_ACTION_CRON_KILL:
					sendAgentFrame(&scv1.AgentControlFrame{
						Payload: &scv1.AgentControlFrame_CronReport{
							CronReport: &scv1.CronExecutionReport{
								RunUuid:     ct.GetRunUuid(),
								JobId:       ct.GetJobId(),
								TriggerType: "MANUAL",
								Status:      "KILLED",
								StartedAtMs: nowMs - 100,
								EndedAtMs:   nowMs,
								ExitCode:    -1,
								ErrorMsg:    "killed by CRON_KILL command",
							},
						},
					})
					sendAgentFrame(&scv1.AgentControlFrame{
						Payload: &scv1.AgentControlFrame_CommandResult{
							CommandResult: &scv1.CommandResult{
								CommandId: req.GetCommandId(),
								TaskId:    req.GetTaskId(),
								Status:    scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED,
								Message:   "killed 1 active cron run(s)",
							},
						},
					})
				}
			}
		}
	}()

	waitUntil(t, 3*time.Second, func() bool {
		return sessMgr.IsOnline(nodeID)
	}, "agent stream registered")

	// 3) Login via HTTP API.
	token := mustLogin(t, router, "admin", "admin123")

	// 4) Create SPECIFIED CronJob via HTTP API -> Center pushes v1 -> Agent replies CronSyncApplied -> node.cron_version == 1.
	createResp := doJSONRequest(t, router, http.MethodPost, "/api/v1/cron-jobs", token, map[string]any{
		"name":               "e2e-echo-job",
		"group_name":         "ops",
		"cron_expr":          "0 0 3 * * *",
		"command":            "echo center-cron-e2e-ok",
		"route_strategy":     "SPECIFIED",
		"node_selector":      map[string]any{"node_ids": []string{nodeID}},
		"concurrency_policy": "SKIP",
		"timeout_sec":        30,
		"enabled":            true,
	}, http.StatusCreated)
	var created struct {
		Job           model.CronJob `json:"job"`
		GlobalVersion uint64        `json:"global_version"`
	}
	_ = json.Unmarshal(createResp, &created)
	if created.GlobalVersion != 1 || created.Job.ID == 0 {
		t.Fatalf("unexpected created job: %+v", created)
	}

	waitUntil(t, 3*time.Second, func() bool {
		n, nErr := st.GetNode(ctx, nodeID)
		agentMu.Lock()
		ver, cnt := appliedVersion, appliedJobCount
		agentMu.Unlock()
		return nErr == nil && n.CronVersion == 1 && ver == 1 && cnt == 1
	}, "Agent applied v1 snapshot and Center updated node.cron_version")

	// 5) Manual trigger via HTTP API -> archived as SUCCEEDED -> verified via GET /api/v1/cron-runs/:run_uuid.
	trigResp := doJSONRequest(t, router, http.MethodPost, fmt.Sprintf("/api/v1/cron-jobs/%d/trigger", created.Job.ID), token, nil, http.StatusAccepted)
	var trig scheduler.TriggerResult
	_ = json.Unmarshal(trigResp, &trig)
	runUUID := trig.Runs[0].RunUUID

	waitUntil(t, 3*time.Second, func() bool {
		r, rErr := st.GetCronRunByUUID(ctx, runUUID)
		return rErr == nil && r.Status == "SUCCEEDED"
	}, "manual triggered cron run archived as SUCCEEDED")

	runResp := doJSONRequest(t, router, http.MethodGet, "/api/v1/cron-runs/"+runUUID, token, nil, http.StatusOK)
	var runDetail struct {
		Run model.CronJobRun `json:"run"`
	}
	_ = json.Unmarshal(runResp, &runDetail)
	if runDetail.Run.OutputTail != "center-cron-e2e-ok" || runDetail.Run.DurationMs != 42 {
		t.Fatalf("unexpected run detail: %+v", runDetail.Run)
	}

	// 6) Verify SyncOfflineCronRuns idempotency (re-sending same run_uuid + late RUNNING does not duplicate or downgrade).
	syncResp, err := teleClient.SyncOfflineCronRuns(authCtx, &scv1.SyncOfflineCronRunsRequest{
		NodeId: nodeID,
		Reports: []*scv1.CronExecutionReport{
			{
				RunUuid:     runUUID,
				JobId:       created.Job.ID,
				TriggerType: "OFFLINE_SYNC",
				Status:      "RUNNING", // late RUNNING must not overwrite SUCCEEDED
				StartedAtMs: runDetail.Run.StartedAtMs,
			},
			{
				RunUuid:     "offline-unique-run-1",
				JobId:       created.Job.ID,
				TriggerType: "OFFLINE_SYNC",
				Status:      "SUCCEEDED",
				StartedAtMs: time.Now().UnixMilli() - 500,
				EndedAtMs:   time.Now().UnixMilli() - 400,
			},
		},
	})
	if err != nil || len(syncResp.GetAckedRunUuids()) != 2 {
		t.Fatalf("SyncOfflineCronRuns failed: resp=%+v err=%v", syncResp, err)
	}
	afterSync, _ := st.GetCronRunByUUID(ctx, runUUID)
	if afterSync.Status != "SUCCEEDED" {
		t.Fatalf("late RUNNING downgraded terminal status to %s", afterSync.Status)
	}

	// 7) Create RANDOM long-running job, trigger manually, then remote-kill via POST /api/v1/cron-runs/:run_uuid/kill.
	createSleepResp := doJSONRequest(t, router, http.MethodPost, "/api/v1/cron-jobs", token, map[string]any{
		"name":           "e2e-sleep-random",
		"cron_expr":      "0 0 4 * * *",
		"command":        "sleep-forever",
		"route_strategy": "RANDOM",
		"node_selector":  map[string]any{"labels": map[string]string{"env": "prod"}},
		"timeout_sec":    60,
		"enabled":        true,
	}, http.StatusCreated)
	var sleepCreated struct {
		Job model.CronJob `json:"job"`
	}
	_ = json.Unmarshal(createSleepResp, &sleepCreated)

	trigSleepResp := doJSONRequest(t, router, http.MethodPost, fmt.Sprintf("/api/v1/cron-jobs/%d/trigger", sleepCreated.Job.ID), token, nil, http.StatusAccepted)
	var sleepTrig scheduler.TriggerResult
	_ = json.Unmarshal(trigSleepResp, &sleepTrig)
	sleepRunUUID := sleepTrig.Runs[0].RunUUID

	waitUntil(t, 3*time.Second, func() bool {
		r, rErr := st.GetCronRunByUUID(ctx, sleepRunUUID)
		return rErr == nil && r.Status == "RUNNING"
	}, "sleep job reaches RUNNING")

	doJSONRequest(t, router, http.MethodPost, "/api/v1/cron-runs/"+sleepRunUUID+"/kill", token, nil, http.StatusAccepted)

	waitUntil(t, 3*time.Second, func() bool {
		r, rErr := st.GetCronRunByUUID(ctx, sleepRunUUID)
		return rErr == nil && r.Status == "KILLED"
	}, "remote CRON_KILL updates run status to KILLED")

	// 8) Verify paginated GET /api/v1/cron-runs returns all 3 unique runs (no duplicates).
	listRunsResp := doJSONRequest(t, router, http.MethodGet, "/api/v1/cron-runs?limit=10", token, nil, http.StatusOK)
	var runsList struct {
		Items []model.CronJobRun `json:"items"`
		Total int64              `json:"total"`
	}
	_ = json.Unmarshal(listRunsResp, &runsList)
	if runsList.Total != 3 || len(runsList.Items) != 3 {
		t.Fatalf("expected 3 unique archived runs, got total=%d len=%d", runsList.Total, len(runsList.Items))
	}

	// 9) Toggle & Delete SPECIFIED job -> Agent receives empty v4 snapshot.
	doJSONRequest(t, router, http.MethodPatch, fmt.Sprintf("/api/v1/cron-jobs/%d/toggle", created.Job.ID), token, map[string]any{"enabled": false}, http.StatusOK)
	doJSONRequest(t, router, http.MethodDelete, fmt.Sprintf("/api/v1/cron-jobs/%d", created.Job.ID), token, nil, http.StatusOK)

	waitUntil(t, 3*time.Second, func() bool {
		agentMu.Lock()
		ver, cnt := appliedVersion, appliedJobCount
		agentMu.Unlock()
		return ver == 4 && cnt == 0
	}, "Agent received empty v4 snapshot after toggle + delete")
}

func mustLogin(t *testing.T, handler http.Handler, username, password string) string {
	t.Helper()
	raw := doJSONRequest(t, handler, http.MethodPost, "/api/v1/auth/login", "", map[string]string{
		"username": username,
		"password": password,
	}, http.StatusOK)
	var out struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.Token == "" {
		t.Fatalf("login decode failed: %s", string(raw))
	}
	return out.Token
}

func doJSONRequest(t *testing.T, handler http.Handler, method, path, token string, body any, wantStatus int) []byte {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, r)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	data := rec.Body.Bytes()
	if rec.Code != wantStatus {
		t.Fatalf("%s %s status=%d want=%d body=%s", method, path, rec.Code, wantStatus, string(data))
	}
	return data
}
