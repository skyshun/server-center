package httpapi_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"server-center/center/internal/auth"
	centercfg "server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/grpcserver"
	"server-center/center/internal/httpapi"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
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
	return pipeAddr("center-e2e")
}

// sseRecorder wraps a pipe-backed ResponseWriter so we can read live SSE frames without binding a TCP port.
type sseRecorder struct {
	header http.Header
	code   int
	pw     *io.PipeWriter
	mu     sync.Mutex
	closed bool
}

func newSSERecorder() (*sseRecorder, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &sseRecorder{
		header: make(http.Header),
		code:   http.StatusOK,
		pw:     pw,
	}, pr
}

func (r *sseRecorder) Header() http.Header         { return r.header }
func (r *sseRecorder) WriteHeader(statusCode int)  { r.code = statusCode }
func (r *sseRecorder) Flush()                      {}
func (r *sseRecorder) Write(p []byte) (int, error) { return r.pw.Write(p) }
func (r *sseRecorder) Close() {
	r.mu.Lock()
	if !r.closed {
		r.closed = true
		_ = r.pw.Close()
	}
	r.mu.Unlock()
}

func TestCenterGRPCAndHTTPSSERoundTrip(t *testing.T) {
	tmp := t.TempDir()
	discardLog := log.New(io.Discard, "", 0)

	cCfg := centercfg.Default()
	cCfg.Database.DSN = filepath.Join(tmp, "center.db")
	cCfg.Auth.DefaultBootstrapToken = "bt_e2e_secret"

	st, err := store.Open("sqlite", cCfg.Database.DSN)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	if err := st.SeedDefaults(context.Background(), "admin", "admin123", cCfg.Auth.DefaultBootstrapToken); err != nil {
		t.Fatalf("SeedDefaults: %v", err)
	}

	authMgr := auth.NewManager(cCfg.Auth.JWTSecret, time.Hour)
	hub := eventhub.New(64)
	sessMgr := session.NewManager(st, hub, discardLog)
	broker := logbroker.New(sessMgr, 64)
	grpcImpl := grpcserver.New(cCfg, st, authMgr, sessMgr, hub, broker, discardLog)

	ln := newPipeListener()
	defer ln.Close()

	grpcSrv := grpc.NewServer()
	scv1.RegisterNodeControlServiceServer(grpcSrv, grpcImpl)
	scv1.RegisterNodeTelemetryServiceServer(grpcSrv, grpcImpl)
	go func() {
		_ = grpcSrv.Serve(ln)
	}()
	defer grpcSrv.Stop()

	router := httpapi.NewRouter(httpapi.Dependencies{
		Config:    cCfg,
		Store:     st,
		Auth:      authMgr,
		Sessions:  sessMgr,
		Hub:       hub,
		LogBroker: broker,
	})

	// Connect a simulated gRPC Agent over net.Pipe
	conn, err := grpc.NewClient(
		"passthrough:///center-e2e",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(ln.DialContext),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	ctrlClient := scv1.NewNodeControlServiceClient(conn)
	teleClient := scv1.NewNodeTelemetryServiceClient(conn)

	// 1. RegisterNode via bootstrap token
	regResp, err := ctrlClient.RegisterNode(context.Background(), &scv1.RegisterNodeRequest{
		BootstrapToken: "bt_e2e_secret",
		Labels:         map[string]string{"env": "staging"},
		HostInfo: &scv1.HostInfo{
			Hostname:      "demo-node-01",
			IpAddrs:       []string{"10.0.1.15"},
			Os:            "linux",
			Arch:          "amd64",
			CpuCores:      4,
			MemTotalBytes: 8 * 1024 * 1024 * 1024,
			AgentVersion:  "v1.0.0",
			Drivers:       []string{"supervisor"},
		},
	})
	if err != nil || regResp.GetNodeId() == "" || regResp.GetNodeSecret() == "" || regResp.GetSessionJwt() == "" {
		t.Fatalf("RegisterNode failed: resp=%+v err=%v", regResp, err)
	}
	nodeID := regResp.GetNodeId()

	// Verify reconnect with persisted (node_id, node_secret) works without bootstrap_token
	regResp2, err := ctrlClient.RegisterNode(context.Background(), &scv1.RegisterNodeRequest{
		NodeId:     nodeID,
		NodeSecret: regResp.GetNodeSecret(),
		HostInfo:   &scv1.HostInfo{Hostname: "demo-node-01", IpAddrs: []string{"10.0.1.15"}, Drivers: []string{"supervisor"}},
	})
	if err != nil || regResp2.GetNodeId() != nodeID {
		t.Fatalf("reconnect RegisterNode failed: resp=%+v err=%v", regResp2, err)
	}

	agentCtx, agentCancel := context.WithCancel(metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer "+regResp2.GetSessionJwt(),
	)))
	defer agentCancel()

	// 2. Open ControlStream + send HeartbeatPing -> receive HeartbeatPong
	ctrlStream, err := ctrlClient.ControlStream(agentCtx)
	if err != nil {
		t.Fatalf("ControlStream: %v", err)
	}

	var ctrlSendMu sync.Mutex
	sendCtrl := func(frame *scv1.AgentControlFrame) error {
		ctrlSendMu.Lock()
		defer ctrlSendMu.Unlock()
		return ctrlStream.Send(frame)
	}

	if err := sendCtrl(&scv1.AgentControlFrame{
		Payload: &scv1.AgentControlFrame_Heartbeat{
			Heartbeat: &scv1.HeartbeatPing{
				Seq:           1,
				AgentRssBytes: 18 * 1024 * 1024,
				Load1:         0.42,
				RunningProcs:  2,
			},
		},
	}); err != nil {
		t.Fatalf("send HeartbeatPing: %v", err)
	}
	pongFrame, err := ctrlStream.Recv()
	if err != nil || pongFrame.GetHeartbeatPong() == nil || pongFrame.GetHeartbeatPong().GetSeq() != 1 {
		t.Fatalf("expected HeartbeatPong seq=1, got frame=%+v err=%v", pongFrame, err)
	}

	// 3. ReportMetrics with processes snapshot
	metricsStream, err := teleClient.ReportMetrics(agentCtx)
	if err != nil {
		t.Fatalf("ReportMetrics: %v", err)
	}
	if err := metricsStream.Send(&scv1.MetricsReport{
		NodeId:        nodeID,
		CollectedAtMs: time.Now().UnixMilli(),
		CpuUsagePct:   25.5,
		MemUsagePct:   48.0,
		DiskUsagePct:  30.0,
		Processes: []*scv1.ProcessInfo{
			{Driver: "supervisor", Name: "order-worker_00", Group: "order-worker", State: scv1.ProcessState_PROCESS_STATE_RUNNING, Pid: 1201},
			{Driver: "supervisor", Name: "report-export_00", Group: "report-export", State: scv1.ProcessState_PROCESS_STATE_RUNNING, Pid: 1202},
		},
	}); err != nil {
		t.Fatalf("send MetricsReport: %v", err)
	}

	// Start Agent command responder goroutine
	stopTailSeen := make(chan string, 2)
	logPushStream, err := teleClient.PushLogStream(agentCtx)
	if err != nil {
		t.Fatalf("PushLogStream: %v", err)
	}

	go func() {
		for {
			f, err := ctrlStream.Recv()
			if err != nil {
				return
			}
			cmd := f.GetCommandReq()
			if cmd == nil {
				continue
			}
			switch cmd.GetAction() {
			case scv1.CommandAction_COMMAND_ACTION_PROC_STOP:
				_ = sendCtrl(&scv1.AgentControlFrame{
					Payload: &scv1.AgentControlFrame_CommandAck{
						CommandAck: &scv1.CommandAck{CommandId: cmd.CommandId, Status: scv1.CommandStatus_COMMAND_STATUS_RUNNING},
					},
				})
				_ = sendCtrl(&scv1.AgentControlFrame{
					Payload: &scv1.AgentControlFrame_CommandResult{
						CommandResult: &scv1.CommandResult{
							CommandId: cmd.CommandId,
							TaskId:    cmd.TaskId,
							Status:    scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED,
							Output:    "stopped ok",
							Processes: []*scv1.ProcessInfo{
								{Driver: "supervisor", Name: "order-worker_00", Group: "order-worker", State: scv1.ProcessState_PROCESS_STATE_STOPPED, Pid: 0},
								{Driver: "supervisor", Name: "report-export_00", Group: "report-export", State: scv1.ProcessState_PROCESS_STATE_RUNNING, Pid: 1202},
							},
						},
					},
				})
			case scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START:
				streamID := cmd.GetLogTarget().GetStreamId()
				_ = logPushStream.Send(&scv1.LogBatch{
					StreamId:   streamID,
					NodeId:     nodeID,
					Seq:        1,
					ProducedMs: time.Now().UnixMilli(),
					Lines:      []string{"[INFO] live log line from supervisor"},
				})
			case scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_STOP:
				stopTailSeen <- cmd.GetLogTarget().GetStreamId()
			}
		}
	}()

	// 4. Web Console Login + Verify Dashboard & Processes API
	token := mustLogin(t, router, "admin", "admin123")

	// Wait briefly for metrics ingestion to commit
	time.Sleep(80 * time.Millisecond)

	var summary struct {
		Nodes struct {
			Online int `json:"online"`
		} `json:"nodes"`
		Processes struct {
			Running int `json:"running"`
		} `json:"processes"`
	}
	doJSON(t, router, http.MethodGet, "/api/v1/dashboard/summary", token, nil, http.StatusOK, &summary)
	if summary.Nodes.Online != 1 || summary.Processes.Running != 2 {
		t.Fatalf("unexpected dashboard summary: %+v", summary)
	}

	// 5. Open global SSE + dispatch 202 async PROC_STOP -> verify task.completed SSE & DB convergence
	sseCtx, sseCancel := context.WithCancel(context.Background())
	sseRec, sseReader := newSSERecorder()
	sseReq := httptest.NewRequest(http.MethodGet, "/api/v1/stream?token="+url.QueryEscape(token), nil).WithContext(sseCtx)
	go func() {
		defer sseRec.Close()
		router.ServeHTTP(sseRec, sseReq)
	}()

	taskCompletedCh := make(chan bool, 1)
	go func() {
		sc := bufio.NewScanner(sseReader)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "event: task.completed") {
				taskCompletedCh <- true
				return
			}
		}
	}()
	time.Sleep(40 * time.Millisecond)

	var actionResp struct {
		Task struct {
			TaskID string `json:"task_id"`
		} `json:"task"`
	}
	doJSON(t, router, http.MethodPost, "/api/v1/processes/action", token, map[string]any{
		"node_ids":     []string{nodeID},
		"driver":       "supervisor",
		"program_name": "order-worker:order-worker_00",
		"action":       "stop",
	}, http.StatusAccepted, &actionResp)

	select {
	case <-taskCompletedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for task.completed SSE event")
	}
	sseCancel()

	var taskResp struct {
		Task struct {
			Status       string `json:"status"`
			SuccessCount int    `json:"success_count"`
		} `json:"task"`
	}
	doJSON(t, router, http.MethodGet, "/api/v1/tasks/"+actionResp.Task.TaskID, token, nil, http.StatusOK, &taskResp)
	if taskResp.Task.Status != "SUCCEEDED" || taskResp.Task.SuccessCount != 1 {
		t.Fatalf("expected task SUCCEEDED, got %+v", taskResp.Task)
	}

	// 6. Open live log SSE -> receive LogBatch -> close SSE -> verify STOP_TAIL dispatched
	logCtx, logCancel := context.WithCancel(context.Background())
	logRec, logReader := newSSERecorder()
	logURL := "/api/v1/stream/logs?node_id=" + url.QueryEscape(nodeID) +
		"&driver=supervisor&program=" + url.QueryEscape("report-export:report-export_00") +
		"&stream_type=stdout&token=" + url.QueryEscape(token)
	logReq := httptest.NewRequest(http.MethodGet, logURL, nil).WithContext(logCtx)
	logDone := make(chan struct{})
	go func() {
		defer close(logDone)
		defer logRec.Close()
		router.ServeHTTP(logRec, logReq)
	}()

	gotBatch := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(logReader)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data: ") && strings.Contains(line, "live log line from supervisor") {
				gotBatch <- line
				return
			}
		}
	}()

	select {
	case <-gotBatch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for live log SSE batch")
	}

	logCancel()
	<-logDone
	select {
	case <-stopTailSeen:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected STOP_TAIL command dispatched to Agent on last SSE disconnect")
	}
	if broker.ActiveStreamCount() != 0 {
		t.Fatalf("expected 0 active log streams, got %d", broker.ActiveStreamCount())
	}

	// 7. Verify embedded SPA placeholder index.html serves at /
	uiRec := httptest.NewRecorder()
	router.ServeHTTP(uiRec, httptest.NewRequest(http.MethodGet, "/", nil))
	if uiRec.Code != http.StatusOK || !strings.Contains(uiRec.Body.String(), "Server Center") {
		t.Fatalf("unexpected SPA fallback response: code=%d", uiRec.Code)
	}
}

func mustLogin(t *testing.T, router http.Handler, username, password string) string {
	t.Helper()
	var resp struct {
		Token string `json:"token"`
	}
	doJSON(t, router, http.MethodPost, "/api/v1/auth/login", "", map[string]string{
		"username": username,
		"password": password,
	}, http.StatusOK, &resp)
	if resp.Token == "" {
		t.Fatalf("login returned empty token")
	}
	return resp.Token
}

func doJSON(t *testing.T, router http.Handler, method, path, token string, body any, wantCode int, out any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != wantCode {
		t.Fatalf("%s %s status=%d want=%d body=%s", method, path, rec.Code, wantCode, rec.Body.String())
	}
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			t.Fatalf("decode %s %s response: %v (raw=%s)", method, path, err, rec.Body.String())
		}
	}
}
