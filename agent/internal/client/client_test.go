package client

import (
	"context"
	"io"
	"log"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"server-center/agent/internal/boltstore"
	"server-center/agent/internal/collector"
	"server-center/agent/internal/config"
	"server-center/agent/internal/logmgr"
	"server-center/agent/internal/procmgr"
	"server-center/pkg/processdriver/mock"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

type pipeListener struct {
	ch      chan net.Conn
	closeCh chan struct{}
	once    sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		ch:      make(chan net.Conn, 16),
		closeCh: make(chan struct{}),
	}
}

func (l *pipeListener) DialContext(_ context.Context, _ string) (net.Conn, error) {
	c1, c2 := net.Pipe()
	select {
	case l.ch <- c1:
		return c2, nil
	case <-l.closeCh:
		_ = c1.Close()
		_ = c2.Close()
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closeCh:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closeCh) })
	return nil
}

type pipeAddr string

func (a pipeAddr) Network() string { return "pipe" }
func (a pipeAddr) String() string  { return string(a) }
func (l *pipeListener) Addr() net.Addr {
	return pipeAddr("test-center")
}

type fakeCenter struct {
	scv1.UnimplementedNodeControlServiceServer
	scv1.UnimplementedNodeTelemetryServiceServer

	mu            sync.Mutex
	registerReqs  []*scv1.RegisterNodeRequest
	authHeaders   []string
	heartbeats    chan *scv1.HeartbeatPing
	acks          chan *scv1.CommandAck
	results       chan *scv1.CommandResult
	cronApplied   chan *scv1.CronSyncApplied
	metrics       chan *scv1.MetricsReport
	logBatches    chan *scv1.LogBatch
	offlineSynced chan []*scv1.CronExecutionReport
	toSend        chan *scv1.CenterControlFrame
	suppressPong  atomic.Bool
}

func newFakeCenter() *fakeCenter {
	return &fakeCenter{
		heartbeats:    make(chan *scv1.HeartbeatPing, 32),
		acks:          make(chan *scv1.CommandAck, 32),
		results:       make(chan *scv1.CommandResult, 32),
		cronApplied:   make(chan *scv1.CronSyncApplied, 8),
		metrics:       make(chan *scv1.MetricsReport, 32),
		logBatches:    make(chan *scv1.LogBatch, 64),
		offlineSynced: make(chan []*scv1.CronExecutionReport, 8),
		toSend:        make(chan *scv1.CenterControlFrame, 32),
	}
}

func (f *fakeCenter) RegisterNode(_ context.Context, req *scv1.RegisterNodeRequest) (*scv1.RegisterNodeResponse, error) {
	f.mu.Lock()
	f.registerReqs = append(f.registerReqs, req)
	f.mu.Unlock()

	nodeID := req.GetNodeId()
	nodeSecret := req.GetNodeSecret()
	if nodeID == "" {
		nodeID = "node-assigned-01"
	}
	if nodeSecret == "" {
		nodeSecret = "secret-issued-xyz"
	}
	return &scv1.RegisterNodeResponse{
		NodeId:       nodeID,
		NodeSecret:   nodeSecret,
		SessionJwt:   "jwt-session-token",
		HeartbeatSec: 1,
		MetricsSec:   1,
	}, nil
}

func (f *fakeCenter) ControlStream(stream scv1.NodeControlService_ControlStreamServer) error {
	if md, ok := metadata.FromIncomingContext(stream.Context()); ok {
		f.mu.Lock()
		f.authHeaders = append(f.authHeaders, md.Get("authorization")...)
		f.mu.Unlock()
	}

	var sendMu sync.Mutex
	sendFrame := func(frame *scv1.CenterControlFrame) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(frame)
	}

	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case <-stream.Context().Done():
				return
			case frame := <-f.toSend:
				_ = sendFrame(frame)
			}
		}
	}()
	defer close(done)

	for {
		frame, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		switch p := frame.Payload.(type) {
		case *scv1.AgentControlFrame_Heartbeat:
			select {
			case f.heartbeats <- p.Heartbeat:
			default:
			}
			if !f.suppressPong.Load() {
				_ = sendFrame(&scv1.CenterControlFrame{
					TimestampMs: time.Now().UnixMilli(),
					Payload: &scv1.CenterControlFrame_HeartbeatPong{
						HeartbeatPong: &scv1.HeartbeatPong{
							Seq:          p.Heartbeat.Seq,
							ServerUnixMs: time.Now().UnixMilli(),
						},
					},
				})
			}
		case *scv1.AgentControlFrame_CommandAck:
			f.acks <- p.CommandAck
		case *scv1.AgentControlFrame_CommandResult:
			f.results <- p.CommandResult
		case *scv1.AgentControlFrame_CronApplied:
			f.cronApplied <- p.CronApplied
		}
	}
}

func (f *fakeCenter) ReportMetrics(stream scv1.NodeTelemetryService_ReportMetricsServer) error {
	for {
		rep, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return stream.SendAndClose(&scv1.TelemetryAck{Ok: true})
			}
			return err
		}
		select {
		case f.metrics <- rep:
		default:
		}
	}
}

func (f *fakeCenter) PushLogStream(stream scv1.NodeTelemetryService_PushLogStreamServer) error {
	for {
		batch, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return stream.SendAndClose(&scv1.TelemetryAck{Ok: true})
			}
			return err
		}
		select {
		case f.logBatches <- batch:
		default:
		}
	}
}

func (f *fakeCenter) SyncOfflineCronRuns(_ context.Context, req *scv1.SyncOfflineCronRunsRequest) (*scv1.SyncOfflineCronRunsResponse, error) {
	f.offlineSynced <- req.GetReports()
	acked := make([]string, 0, len(req.GetReports()))
	for _, r := range req.GetReports() {
		acked = append(acked, r.GetRunUuid())
	}
	return &scv1.SyncOfflineCronRunsResponse{AckedRunUuids: acked}, nil
}

func TestBackoffJitterAndReset(t *testing.T) {
	b := NewBackoff(1*time.Second, 60*time.Second)
	for i := 0; i < 10; i++ {
		d := b.Next()
		if i == 0 && (d < 800*time.Millisecond || d > 1200*time.Millisecond) {
			t.Fatalf("attempt 0 out of jitter bounds [0.8s, 1.2s]: %v", d)
		}
		if d > 72*time.Second {
			t.Fatalf("exceeded max*1.2 cap: %v", d)
		}
	}
	if b.Attempt() != 10 {
		t.Fatalf("expected attempt=10, got %d", b.Attempt())
	}
	b.Reset()
	if b.Attempt() != 0 {
		t.Fatalf("expected attempt=0 after Reset")
	}
}

func TestAgentClientEndToEndSessionAndIdempotency(t *testing.T) {
	tmp := t.TempDir()
	store, err := boltstore.Open(filepath.Join(tmp, "agent.db"))
	if err != nil {
		t.Fatalf("boltstore.Open: %v", err)
	}
	defer store.Close()

	// Seed one pending offline cron run to verify SyncOfflineCronRuns on connect.
	if err := store.PutPendingRun(&scv1.CronExecutionReport{
		RunUuid:     "offline-run-1",
		JobId:       99,
		TriggerType: "OFFLINE_SYNC",
		Status:      "SUCCEEDED",
		StartedAtMs: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("PutPendingRun: %v", err)
	}

	mockDrv, err := mock.New(mock.Options{
		LogDir:      filepath.Join(tmp, "logs"),
		ConfDir:     filepath.Join(tmp, "conf.d"),
		LogInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("mock.New: %v", err)
	}
	defer mockDrv.Close()

	pm := procmgr.New(mockDrv)
	lm := logmgr.New(logmgr.Options{
		MaxStreams:    4,
		IdleTTL:       10 * time.Second,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  15 * time.Millisecond,
		Resolver:      pm,
	})
	defer lm.StopAll()

	ln := newPipeListener()
	defer ln.Close()

	center := newFakeCenter()
	grpcSrv := grpc.NewServer()
	scv1.RegisterNodeControlServiceServer(grpcSrv, center)
	scv1.RegisterNodeTelemetryServiceServer(grpcSrv, center)
	go func() {
		_ = grpcSrv.Serve(ln)
	}()
	defer grpcSrv.Stop()

	cfg := config.Default()
	cfg.Center.BootstrapToken = "bt_test_bootstrap"

	ac, err := New(Options{
		Config:    cfg,
		Store:     store,
		Collector: collector.New("", "unit-test-host"),
		ProcMgr:   pm,
		LogMgr:    lm,
		Logger:    log.New(io.Discard, "", 0),
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(ln.DialContext),
		},
		HeartbeatIntervalOverride: 100 * time.Millisecond,
		PongTimeout:               2 * time.Second,
		MetricsIntervalOverride:   150 * time.Millisecond,
		BackoffBase:               50 * time.Millisecond,
		BackoffMax:                200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ac.Run(ctx)
	}()

	// 1. Verify HeartbeatPing & persisted identity
	select {
	case hb := <-center.heartbeats:
		if hb.AgentRssBytes == 0 || hb.RunningProcs == 0 {
			t.Fatalf("unexpected HeartbeatPing: %+v", hb)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for HeartbeatPing")
	}

	id, err := store.GetIdentity()
	if err != nil || id.NodeID != "node-assigned-01" || id.NodeSecret != "secret-issued-xyz" {
		t.Fatalf("expected persisted node identity, got %+v err=%v", id, err)
	}

	// 2. Verify MetricsReport on TelemetryStream
	select {
	case rep := <-center.metrics:
		if rep.NodeId != "node-assigned-01" || len(rep.Processes) != 4 {
			t.Fatalf("unexpected MetricsReport: node=%s procs=%d", rep.NodeId, len(rep.Processes))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for MetricsReport")
	}

	// 3. Verify offline cron run synced & deleted from bbolt
	select {
	case synced := <-center.offlineSynced:
		if len(synced) != 1 || synced[0].RunUuid != "offline-run-1" {
			t.Fatalf("unexpected offline synced reports: %+v", synced)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for SyncOfflineCronRuns")
	}
	time.Sleep(50 * time.Millisecond)
	rem, _ := store.ListPendingRuns(10)
	if len(rem) != 0 {
		t.Fatalf("expected pending_runs emptied after ack, got %d", len(rem))
	}

	// 4. Send PROC_STOP command and verify Ack + Result
	stopCmd := &scv1.CenterControlFrame{
		Payload: &scv1.CenterControlFrame_CommandReq{
			CommandReq: &scv1.CommandRequest{
				CommandId: "cmd-stop-01",
				TaskId:    "task-1",
				Action:    scv1.CommandAction_COMMAND_ACTION_PROC_STOP,
				Target: &scv1.CommandRequest_ProcTarget{
					ProcTarget: &scv1.ProcessActionTarget{
						Driver:      "mock",
						ProgramName: "report-export:report-export_00",
					},
				},
			},
		},
	}
	center.toSend <- stopCmd

	select {
	case ack := <-center.acks:
		if ack.CommandId != "cmd-stop-01" || ack.Status != scv1.CommandStatus_COMMAND_STATUS_RUNNING {
			t.Fatalf("unexpected CommandAck: %+v", ack)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for CommandAck")
	}

	select {
	case res := <-center.results:
		if res.CommandId != "cmd-stop-01" || res.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
			t.Fatalf("unexpected CommandResult: %+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for CommandResult")
	}

	// 5. Resend identical command_id -> must replay cached CommandResult without new RUNNING ack
	center.toSend <- stopCmd
	select {
	case res := <-center.results:
		if res.CommandId != "cmd-stop-01" || res.Status != scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED {
			t.Fatalf("unexpected replayed CommandResult: %+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for idempotent cached CommandResult")
	}

	// 6. Start live log tail via CommandRequest and verify LogBatch arrives on PushLogStream
	center.toSend <- &scv1.CenterControlFrame{
		Payload: &scv1.CenterControlFrame_CommandReq{
			CommandReq: &scv1.CommandRequest{
				CommandId: "cmd-log-01",
				Action:    scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START,
				Target: &scv1.CommandRequest_LogTarget{
					LogTarget: &scv1.LogTailTarget{
						StreamId:    "stream-demo-1",
						Driver:      "mock",
						ProgramName: "order-worker:order-worker_00",
						StreamType:  "stdout",
						TailLines:   10,
					},
				},
			},
		},
	}

	select {
	case batch := <-center.logBatches:
		if batch.StreamId != "stream-demo-1" || batch.NodeId != "node-assigned-01" || len(batch.Lines) == 0 {
			t.Fatalf("unexpected LogBatch: %+v", batch)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for LogBatch on PushLogStream")
	}

	// 7. Push CronSyncSnapshot -> verify CronSyncApplied + bbolt storage
	center.toSend <- &scv1.CenterControlFrame{
		Payload: &scv1.CenterControlFrame_CronSnapshot{
			CronSnapshot: &scv1.CronSyncSnapshot{
				Version: 3,
				Jobs: []*scv1.CronJobSpec{
					{JobId: 101, Name: "daily-job", CronExpr: "0 0 2 * * *", Command: "echo ok", Enabled: true},
				},
			},
		},
	}
	select {
	case applied := <-center.cronApplied:
		if applied.Version != 3 || applied.JobsCount != 1 {
			t.Fatalf("unexpected CronSyncApplied: %+v", applied)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for CronSyncApplied")
	}

	cancel()
	<-runDone
	if lm.ActiveCount() != 0 {
		t.Fatalf("expected all log tail streams stopped on shutdown, got %d", lm.ActiveCount())
	}
}

func TestAgentClientPongTimeoutTriggersReconnect(t *testing.T) {
	tmp := t.TempDir()
	store, err := boltstore.Open(filepath.Join(tmp, "agent.db"))
	if err != nil {
		t.Fatalf("boltstore.Open: %v", err)
	}
	defer store.Close()

	ln := newPipeListener()
	defer ln.Close()

	center := newFakeCenter()
	center.suppressPong.Store(true) // withhold HeartbeatPong to force reconnect!

	grpcSrv := grpc.NewServer()
	scv1.RegisterNodeControlServiceServer(grpcSrv, center)
	scv1.RegisterNodeTelemetryServiceServer(grpcSrv, center)
	go func() {
		_ = grpcSrv.Serve(ln)
	}()
	defer grpcSrv.Stop()

	cfg := config.Default()
	cfg.Center.BootstrapToken = "bt_first_only"

	ac, err := New(Options{
		Config:    cfg,
		Store:     store,
		Collector: collector.New("", "reconnect-host"),
		ProcMgr:   procmgr.New(),
		Logger:    log.New(io.Discard, "", 0),
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(ln.DialContext),
		},
		HeartbeatIntervalOverride: 60 * time.Millisecond,
		PongTimeout:               120 * time.Millisecond,
		MetricsIntervalOverride:   time.Second,
		BackoffBase:               30 * time.Millisecond,
		BackoffMax:                60 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- ac.Run(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		center.mu.Lock()
		n := len(center.registerReqs)
		center.mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	cancel()
	<-runDone

	center.mu.Lock()
	defer center.mu.Unlock()
	if len(center.registerReqs) < 2 {
		t.Fatalf("expected reconnect (>=2 RegisterNode calls) after pong timeout, got %d", len(center.registerReqs))
	}
	// First call used bootstrap_token; second call used persisted node_id + node_secret without bootstrap_token!
	if center.registerReqs[0].BootstrapToken != "bt_first_only" || center.registerReqs[0].NodeSecret != "" {
		t.Fatalf("unexpected 1st register request: %+v", center.registerReqs[0])
	}
	if center.registerReqs[1].NodeId != "node-assigned-01" || center.registerReqs[1].NodeSecret != "secret-issued-xyz" || center.registerReqs[1].BootstrapToken != "" {
		t.Fatalf("expected 2nd register to reuse persisted identity, got: %+v", center.registerReqs[1])
	}
}
