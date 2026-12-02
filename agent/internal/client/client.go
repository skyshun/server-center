package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"server-center/agent/internal/boltstore"
	"server-center/agent/internal/collector"
	"server-center/agent/internal/config"
	"server-center/agent/internal/logmgr"
	"server-center/agent/internal/procmgr"
	"server-center/pkg/transport"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

const (
	defaultHeartbeatInterval   = 10 * time.Second
	defaultPongTimeout         = 5 * time.Second
	defaultMetricsInterval     = 15 * time.Second
	defaultCleanupInterval     = 1 * time.Hour
	defaultOfflineSyncInterval = 30 * time.Second
	defaultLogSendQueueSize    = 256
	offlineSyncBatchSize       = 100
)

// ErrNotConnected indicates no active ControlStream session is currently available.
var ErrNotConnected = errors.New("agent client: control stream not connected")

// CronHandler integrates AgentClient with the local autonomous CronRunner.
type CronHandler interface {
	ApplySnapshot(ctx context.Context, snap *scv1.CronSyncSnapshot) error
	ExecuteCommand(ctx context.Context, req *scv1.CommandRequest) *scv1.CommandResult
	ActiveRuns() int32
	SetReporter(fn func(*scv1.CronExecutionReport) error)
	SetPendingNotifier(fn func())
}

// UpgradeHandler abstracts COMMAND_ACTION_SELF_UPGRADE execution.
type UpgradeHandler interface {
	ExecuteCommand(ctx context.Context, req *scv1.CommandRequest) *scv1.CommandResult
}

// Options wires dependencies and optional overrides for AgentClient.
type Options struct {
	Config         config.Config
	Store          *boltstore.Store
	Collector      *collector.Collector
	ProcMgr        *procmgr.Manager
	LogMgr         *logmgr.Manager
	CronHandler    CronHandler
	UpgradeHandler UpgradeHandler
	Logger         *log.Logger

	// Optional Phase 2/3 extension hooks.
	ExtraCommandHandler func(ctx context.Context, req *scv1.CommandRequest) *scv1.CommandResult
	OnCronSnapshot      func(ctx context.Context, snap *scv1.CronSyncSnapshot) error
	ActiveCronRunsFn    func() int32

	// Optional transport / timing overrides (primarily for unit tests).
	DialOptions               []grpc.DialOption
	HeartbeatIntervalOverride time.Duration
	PongTimeout               time.Duration
	MetricsIntervalOverride   time.Duration
	OfflineSyncInterval       time.Duration
	BackoffBase               time.Duration
	BackoffMax                time.Duration
	StableReset               time.Duration
	CleanupInterval           time.Duration
}

// AgentClient maintains the persistent reverse gRPC connection to Control Center,
// separating the high-priority ControlStream from the rate-limited TelemetryStream.
type AgentClient struct {
	opts          Options
	logger        *log.Logger
	backoff       *Backoff
	startedAt     time.Time
	logQueue      chan *scv1.LogBatch
	pendingSyncCh chan struct{}

	ctrlMu   sync.RWMutex
	ctrlSend func(*scv1.AgentControlFrame) error

	heartbeatSeq atomic.Uint64
}

// New creates a configured AgentClient ready to Run.
func New(opts Options) (*AgentClient, error) {
	if opts.Store == nil {
		return nil, errors.New("agent client: boltstore is required")
	}
	if opts.Collector == nil {
		opts.Collector = collector.New(opts.Config.Node.DiskPath, opts.Config.Node.HostnameOverride)
	}
	if opts.ProcMgr == nil {
		opts.ProcMgr = procmgr.New()
	}
	if opts.LogMgr == nil {
		opts.LogMgr = logmgr.New(logmgr.Options{
			MaxStreams: opts.Config.LogTail.MaxStreams,
			IdleTTL:    opts.Config.LogTail.IdleTTL(),
			Resolver:   opts.ProcMgr,
		})
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.Default()
	}
	if opts.PongTimeout <= 0 {
		opts.PongTimeout = defaultPongTimeout
	}
	if opts.StableReset <= 0 {
		opts.StableReset = DefaultStableReset
	}
	if opts.CleanupInterval <= 0 {
		opts.CleanupInterval = defaultCleanupInterval
	}
	if opts.OfflineSyncInterval <= 0 {
		opts.OfflineSyncInterval = defaultOfflineSyncInterval
	}

	ac := &AgentClient{
		opts:          opts,
		logger:        logger,
		backoff:       NewBackoff(opts.BackoffBase, opts.BackoffMax),
		startedAt:     time.Now(),
		logQueue:      make(chan *scv1.LogBatch, defaultLogSendQueueSize),
		pendingSyncCh: make(chan struct{}, 1),
	}
	if opts.CronHandler != nil {
		opts.CronHandler.SetReporter(ac.SendCronReport)
		opts.CronHandler.SetPendingNotifier(ac.NotifyPendingRuns)
	}
	return ac, nil
}

// Run executes the resilient reconnect loop until ctx is canceled.
func (c *AgentClient) Run(ctx context.Context) error {
	// Background hourly cleanup of expired 24h command idempotency entries.
	cleanupDone := make(chan struct{})
	go func() {
		defer close(cleanupDone)
		ticker := time.NewTicker(c.opts.CleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if deleted, err := c.opts.Store.CleanupExpiredCommands(now); err == nil && deleted > 0 {
					c.logger.Printf("[agent] cleaned %d expired command idempotency records", deleted)
				}
			}
		}
	}()
	defer func() {
		c.opts.LogMgr.StopAll()
		<-cleanupDone
	}()

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		err := c.runSession(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		wait := c.backoff.Next()
		c.logger.Printf("[agent] session ended (%v); reconnecting in %v (attempt=%d)", err, wait.Round(time.Millisecond), c.backoff.Attempt())
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// EnqueueLogBatch pushes a LogBatch onto the isolated TelemetryStream send queue without blocking.
// If the queue is saturated, the oldest queued batch is dropped to preserve fresh logs and protect ControlStream.
func (c *AgentClient) EnqueueLogBatch(batch *scv1.LogBatch) {
	if batch == nil {
		return
	}
	select {
	case c.logQueue <- batch:
		return
	default:
	}
	// Evict one oldest batch and retry non-blockingly.
	select {
	case evicted := <-c.logQueue:
		batch.DroppedLines += evicted.DroppedLines + uint64(len(evicted.Lines))
		if evicted.Rotated {
			batch.Rotated = true
		}
	default:
	}
	select {
	case c.logQueue <- batch:
	default:
	}
}

// SendCronReport pushes a real-time CronExecutionReport over the active ControlStream.
// Returns ErrNotConnected if the agent is currently disconnected from Control Center.
func (c *AgentClient) SendCronReport(report *scv1.CronExecutionReport) error {
	if report == nil {
		return nil
	}
	send := c.getControlSender()
	if send == nil {
		return ErrNotConnected
	}
	return send(&scv1.AgentControlFrame{
		TimestampMs: time.Now().UnixMilli(),
		Payload: &scv1.AgentControlFrame_CronReport{
			CronReport: report,
		},
	})
}

// NotifyPendingRuns signals the active session (if any) to flush bbolt pending_runs promptly.
func (c *AgentClient) NotifyPendingRuns() {
	select {
	case c.pendingSyncCh <- struct{}{}:
	default:
	}
}

func (c *AgentClient) setControlSender(fn func(*scv1.AgentControlFrame) error) {
	c.ctrlMu.Lock()
	c.ctrlSend = fn
	c.ctrlMu.Unlock()
}

func (c *AgentClient) getControlSender() func(*scv1.AgentControlFrame) error {
	c.ctrlMu.RLock()
	fn := c.ctrlSend
	c.ctrlMu.RUnlock()
	return fn
}

func (c *AgentClient) runSession(ctx context.Context) error {
	conn, regResp, err := c.dialAndRegister(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	nodeID := regResp.GetNodeId()
	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer func() {
		sessionCancel()
		// Release all open host log file descriptors whenever connection drops.
		c.opts.LogMgr.StopAll()
	}()

	authCtx := metadata.NewOutgoingContext(sessionCtx, metadata.Pairs(
		"authorization", "Bearer "+regResp.GetSessionJwt(),
		"x-node-id", nodeID,
	))

	ctrlClient := scv1.NewNodeControlServiceClient(conn)
	teleClient := scv1.NewNodeTelemetryServiceClient(conn)

	ctrlStream, err := ctrlClient.ControlStream(authCtx)
	if err != nil {
		return fmt.Errorf("open ControlStream: %w", err)
	}

	// Reset reconnect backoff once ControlStream survives stably for StableReset (default 30s).
	stableTimer := time.AfterFunc(c.opts.StableReset, func() {
		c.backoff.Reset()
	})
	defer stableTimer.Stop()

	heartbeatInterval := defaultHeartbeatInterval
	if regResp.GetHeartbeatSec() > 0 {
		heartbeatInterval = time.Duration(regResp.GetHeartbeatSec()) * time.Second
	}
	if c.opts.HeartbeatIntervalOverride > 0 {
		heartbeatInterval = c.opts.HeartbeatIntervalOverride
	}

	metricsInterval := defaultMetricsInterval
	if regResp.GetMetricsSec() > 0 {
		metricsInterval = time.Duration(regResp.GetMetricsSec()) * time.Second
	}
	if c.opts.MetricsIntervalOverride > 0 {
		metricsInterval = c.opts.MetricsIntervalOverride
	}

	var sendMu sync.Mutex
	sendControl := func(frame *scv1.AgentControlFrame) error {
		if frame.TimestampMs == 0 {
			frame.TimestampMs = time.Now().UnixMilli()
		}
		sendMu.Lock()
		defer sendMu.Unlock()
		return ctrlStream.Send(frame)
	}
	c.setControlSender(sendControl)
	defer c.setControlSender(nil)

	var wg sync.WaitGroup

	// Isolated data plane: metrics reporting stream.
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.runMetricsLoop(authCtx, teleClient, nodeID, metricsInterval)
	}()

	// Isolated data plane: batched log push stream.
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.runLogPushLoop(authCtx, teleClient)
	}()

	// Isolated data plane: offline cron runs batch sync on reconnect and on demand.
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.runOfflineCronSyncLoop(authCtx, teleClient, nodeID)
	}()

	// High-priority control plane: heartbeat sender + pong timeout watchdog.
	var pongMu sync.Mutex
	var awaitingPong bool
	var awaitingSince time.Time
	markPongReceived := func() {
		pongMu.Lock()
		awaitingPong = false
		pongMu.Unlock()
	}

	heartbeatErrCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.runHeartbeatLoop(sessionCtx, heartbeatInterval, sendControl, &pongMu, &awaitingPong, &awaitingSince, heartbeatErrCh, sessionCancel)
	}()

	// Receive loop on ControlStream.
	var recvErr error
	for {
		frame, err := ctrlStream.Recv()
		if err != nil {
			recvErr = err
			break
		}
		switch payload := frame.Payload.(type) {
		case *scv1.CenterControlFrame_HeartbeatPong:
			markPongReceived()

		case *scv1.CenterControlFrame_CronSnapshot:
			c.handleCronSnapshot(sessionCtx, payload.CronSnapshot, sendControl)

		case *scv1.CenterControlFrame_CommandReq:
			req := payload.CommandReq
			wg.Add(1)
			go func() {
				defer wg.Done()
				c.handleCommand(sessionCtx, nodeID, req, sendControl)
			}()
		}
	}

	sessionCancel()
	wg.Wait()

	select {
	case hbErr := <-heartbeatErrCh:
		if hbErr != nil {
			return hbErr
		}
	default:
	}
	if recvErr != nil && !errors.Is(recvErr, io.EOF) {
		return fmt.Errorf("ControlStream recv: %w", recvErr)
	}
	return errors.New("ControlStream closed by peer")
}

func (c *AgentClient) dialAndRegister(ctx context.Context) (*grpc.ClientConn, *scv1.RegisterNodeResponse, error) {
	conn, err := c.dialDirect(ctx)
	if err == nil {
		regResp, regErr := c.registerOnConn(ctx, conn)
		if regErr == nil {
			return conn, regResp, nil
		}
		_ = conn.Close()
		err = regErr
	}

	// Fallback to WebSocket-tunneled gRPC if configured and no custom test DialOptions override dialing.
	wsURL := strings.TrimSpace(c.opts.Config.Center.WSFallbackURL)
	if wsURL != "" && len(c.opts.DialOptions) == 0 {
		c.logger.Printf("[agent] direct gRPC failed (%v); trying WebSocket fallback %s", err, wsURL)
		wsConn, wsErr := c.dialWebSocket(ctx, wsURL)
		if wsErr != nil {
			return nil, nil, fmt.Errorf("direct dial (%v) and ws fallback (%v) both failed", err, wsErr)
		}
		regResp, regErr := c.registerOnConn(ctx, wsConn)
		if regErr != nil {
			_ = wsConn.Close()
			return nil, nil, fmt.Errorf("register over ws fallback: %w", regErr)
		}
		return wsConn, regResp, nil
	}

	return nil, nil, err
}

func (c *AgentClient) dialDirect(ctx context.Context) (*grpc.ClientConn, error) {
	if len(c.opts.DialOptions) > 0 {
		target := c.opts.Config.Center.GRPCAddr
		if target == "" {
			target = "passthrough:///test-center"
		}
		return grpc.NewClient(target, c.opts.DialOptions...)
	}

	var dialOpts []grpc.DialOption
	if c.opts.Config.Center.TLSEnabled || c.opts.Config.Center.TLS.Enabled {
		tlsCfg, err := transport.BuildClientTLSConfig(c.opts.Config.Center.TLS)
		if err != nil {
			return nil, fmt.Errorf("build client tls config: %w", err)
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	target := strings.TrimSpace(c.opts.Config.Center.GRPCAddr)
	if target == "" {
		return nil, errors.New("center.grpc_addr is empty")
	}
	return grpc.NewClient(target, dialOpts...)
}

func (c *AgentClient) dialWebSocket(_ context.Context, rawURL string) (*grpc.ClientConn, error) {
	var tlsCfg transport.TLSConfig
	if c.opts.Config.Center.TLSEnabled || c.opts.Config.Center.TLS.Enabled {
		tlsCfg = c.opts.Config.Center.TLS
		tlsCfg.Enabled = true
	}
	clientTLSConfig, err := transport.BuildClientTLSConfig(tlsCfg)
	if err != nil {
		return nil, err
	}

	dialOpts := []grpc.DialOption{
		// TLS is terminated at the outer wss:// WebSocket layer; inner gRPC runs over the encrypted WSNetConn.
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(dialCtx context.Context, _ string) (net.Conn, error) {
			return transport.DialWebSocketContext(dialCtx, rawURL, nil, clientTLSConfig)
		}),
	}
	return grpc.NewClient("passthrough:///grpc-ws", dialOpts...)
}

func (c *AgentClient) registerOnConn(ctx context.Context, conn *grpc.ClientConn) (*scv1.RegisterNodeResponse, error) {
	identity, err := c.opts.Store.GetIdentity()
	if err != nil {
		return nil, fmt.Errorf("load node identity: %w", err)
	}
	cronVer, err := c.opts.Store.GetCronVersion()
	if err != nil {
		return nil, fmt.Errorf("load cron version: %w", err)
	}

	regCtx, cancel := context.WithTimeout(ctx, c.opts.Config.Center.DialTimeout())
	defer cancel()

	drivers := c.opts.ProcMgr.AvailableDrivers(regCtx)
	hostInfo := c.opts.Collector.HostInfo(regCtx, drivers)

	req := &scv1.RegisterNodeRequest{
		NodeId:           identity.NodeID,
		NodeSecret:       identity.NodeSecret,
		HostInfo:         hostInfo,
		Labels:           c.opts.Config.Node.Labels,
		LocalCronVersion: cronVer,
	}
	// Only send bootstrap_token when node has not yet been issued a persistent node_secret.
	if identity.NodeSecret == "" {
		req.BootstrapToken = c.opts.Config.Center.BootstrapToken
	}

	ctrlClient := scv1.NewNodeControlServiceClient(conn)
	resp, err := ctrlClient.RegisterNode(regCtx, req)
	if err != nil {
		return nil, fmt.Errorf("RegisterNode: %w", err)
	}
	if strings.TrimSpace(resp.GetNodeId()) == "" {
		return nil, errors.New("RegisterNode returned empty node_id")
	}

	newID := boltstore.NodeIdentity{
		NodeID:     resp.GetNodeId(),
		NodeSecret: identity.NodeSecret,
	}
	if resp.GetNodeSecret() != "" {
		newID.NodeSecret = resp.GetNodeSecret()
	}
	if newID != identity {
		if err := c.opts.Store.SaveIdentity(newID); err != nil {
			return nil, fmt.Errorf("persist node identity: %w", err)
		}
	}
	return resp, nil
}

func (c *AgentClient) runHeartbeatLoop(
	ctx context.Context,
	interval time.Duration,
	sendControl func(*scv1.AgentControlFrame) error,
	pongMu *sync.Mutex,
	awaitingPong *bool,
	awaitingSince *time.Time,
	errCh chan<- error,
	cancelSession context.CancelFunc,
) {
	sendPing := func() error {
		seq := c.heartbeatSeq.Add(1)
		cronVer, _ := c.opts.Store.GetCronVersion()
		var activeCron int32
		if c.opts.CronHandler != nil {
			activeCron = c.opts.CronHandler.ActiveRuns()
		} else if c.opts.ActiveCronRunsFn != nil {
			activeCron = c.opts.ActiveCronRunsFn()
		}

		pongMu.Lock()
		if !*awaitingPong {
			*awaitingPong = true
			*awaitingSince = time.Now()
		}
		pongMu.Unlock()

		return sendControl(&scv1.AgentControlFrame{
			TimestampMs: time.Now().UnixMilli(),
			Payload: &scv1.AgentControlFrame_Heartbeat{
				Heartbeat: &scv1.HeartbeatPing{
					Seq:              seq,
					AgentUptimeSec:   int64(time.Since(c.startedAt).Seconds()),
					AgentRssBytes:    c.opts.Collector.AgentRSSBytes(ctx),
					Load1:            c.opts.Collector.Load1(ctx),
					RunningProcs:     c.opts.ProcMgr.RunningCount(ctx),
					ActiveCronRuns:   activeCron,
					LocalCronVersion: cronVer,
				},
			},
		})
	}

	// Send initial heartbeat immediately upon stream open.
	if err := sendPing(); err != nil {
		errCh <- fmt.Errorf("send initial heartbeat: %w", err)
		cancelSession()
		return
	}

	hbTicker := time.NewTicker(interval)
	defer hbTicker.Stop()

	checkStep := min(c.opts.PongTimeout/2, 500*time.Millisecond)
	if checkStep < 20*time.Millisecond {
		checkStep = 20 * time.Millisecond
	}
	watchdog := time.NewTicker(checkStep)
	defer watchdog.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-watchdog.C:
			pongMu.Lock()
			timedOut := *awaitingPong && time.Since(*awaitingSince) >= c.opts.PongTimeout
			pongMu.Unlock()
			if timedOut {
				errCh <- fmt.Errorf("heartbeat pong timeout after %v", c.opts.PongTimeout)
				cancelSession()
				return
			}
		case <-hbTicker.C:
			if err := sendPing(); err != nil {
				errCh <- fmt.Errorf("send heartbeat: %w", err)
				cancelSession()
				return
			}
		}
	}
}

func (c *AgentClient) handleCommand(
	ctx context.Context,
	nodeID string,
	req *scv1.CommandRequest,
	sendControl func(*scv1.AgentControlFrame) error,
) {
	if req == nil || strings.TrimSpace(req.GetCommandId()) == "" {
		return
	}
	cmdID := req.GetCommandId()

	// Idempotency check in bbolt executed_cmds bucket.
	existing, claimed, err := c.opts.Store.TryBeginCommand(cmdID, boltstore.DefaultCommandTTL)
	if err != nil {
		_ = sendControl(&scv1.AgentControlFrame{
			Payload: &scv1.AgentControlFrame_CommandResult{
				CommandResult: &scv1.CommandResult{
					CommandId: cmdID,
					TaskId:    req.GetTaskId(),
					Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
					ExitCode:  1,
					Message:   fmt.Sprintf("local idempotency store error: %v", err),
				},
			},
		})
		return
	}

	if !claimed && existing != nil {
		if existing.Status == scv1.CommandStatus_COMMAND_STATUS_RUNNING {
			// Command already in-flight; send RUNNING ack without re-executing.
			_ = sendControl(&scv1.AgentControlFrame{
				Payload: &scv1.AgentControlFrame_CommandAck{
					CommandAck: &scv1.CommandAck{
						CommandId: cmdID,
						Status:    scv1.CommandStatus_COMMAND_STATUS_RUNNING,
						Message:   "command already running (deduplicated)",
					},
				},
			})
			return
		}
		// Terminal cached result: replay directly without re-executing.
		if cached, decErr := existing.DecodeResult(); decErr == nil && cached != nil {
			_ = sendControl(&scv1.AgentControlFrame{
				Payload: &scv1.AgentControlFrame_CommandResult{
					CommandResult: cached,
				},
			})
			return
		}
	}

	// Send immediate RUNNING acknowledgement.
	_ = sendControl(&scv1.AgentControlFrame{
		Payload: &scv1.AgentControlFrame_CommandAck{
			CommandAck: &scv1.CommandAck{
				CommandId: cmdID,
				Status:    scv1.CommandStatus_COMMAND_STATUS_RUNNING,
				Message:   "command accepted",
			},
		},
	})

	var result *scv1.CommandResult
	switch req.GetAction() {
	case scv1.CommandAction_COMMAND_ACTION_PROC_LIST,
		scv1.CommandAction_COMMAND_ACTION_PROC_START,
		scv1.CommandAction_COMMAND_ACTION_PROC_STOP,
		scv1.CommandAction_COMMAND_ACTION_PROC_RESTART,
		scv1.CommandAction_COMMAND_ACTION_PROC_RELOAD,
		scv1.CommandAction_COMMAND_ACTION_PROC_WRITE_CONF:
		result = c.opts.ProcMgr.ExecuteCommand(ctx, req)

	case scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START,
		scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_STOP:
		result = c.opts.LogMgr.ExecuteCommand(ctx, nodeID, req, c.EnqueueLogBatch)

	case scv1.CommandAction_COMMAND_ACTION_CRON_TRIGGER,
		scv1.CommandAction_COMMAND_ACTION_CRON_KILL:
		if c.opts.CronHandler != nil {
			result = c.opts.CronHandler.ExecuteCommand(ctx, req)
		} else if c.opts.ExtraCommandHandler != nil {
			result = c.opts.ExtraCommandHandler(ctx, req)
		} else {
			result = &scv1.CommandResult{
				CommandId: cmdID,
				TaskId:    req.GetTaskId(),
				Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
				ExitCode:  1,
				Message:   fmt.Sprintf("action %s not supported: cron handler not configured", req.GetAction().String()),
			}
		}

	case scv1.CommandAction_COMMAND_ACTION_SELF_UPGRADE:
		if c.opts.UpgradeHandler != nil {
			result = c.opts.UpgradeHandler.ExecuteCommand(ctx, req)
		} else if c.opts.ExtraCommandHandler != nil {
			result = c.opts.ExtraCommandHandler(ctx, req)
		} else {
			result = &scv1.CommandResult{
				CommandId: cmdID,
				TaskId:    req.GetTaskId(),
				Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
				ExitCode:  1,
				Message:   "self-upgrade handler not configured on this agent",
			}
		}

	default:
		if c.opts.ExtraCommandHandler != nil {
			result = c.opts.ExtraCommandHandler(ctx, req)
		} else {
			result = &scv1.CommandResult{
				CommandId: cmdID,
				TaskId:    req.GetTaskId(),
				Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
				ExitCode:  1,
				Message:   fmt.Sprintf("action %s not supported by this agent", req.GetAction().String()),
			}
		}
	}

	if result == nil {
		result = &scv1.CommandResult{
			CommandId: cmdID,
			TaskId:    req.GetTaskId(),
			Status:    scv1.CommandStatus_COMMAND_STATUS_FAILED,
			ExitCode:  1,
			Message:   "command handler returned nil result",
		}
	}
	result.CommandId = cmdID
	if result.TaskId == "" {
		result.TaskId = req.GetTaskId()
	}

	_ = c.opts.Store.CompleteCommand(cmdID, result, boltstore.DefaultCommandTTL)
	_ = sendControl(&scv1.AgentControlFrame{
		Payload: &scv1.AgentControlFrame_CommandResult{
			CommandResult: result,
		},
	})
}

func (c *AgentClient) handleCronSnapshot(
	ctx context.Context,
	snap *scv1.CronSyncSnapshot,
	sendControl func(*scv1.AgentControlFrame) error,
) {
	if snap == nil {
		return
	}
	if c.opts.CronHandler != nil {
		if err := c.opts.CronHandler.ApplySnapshot(ctx, snap); err != nil {
			c.logger.Printf("[agent] apply cron snapshot v%d failed: %v", snap.GetVersion(), err)
			return
		}
	} else {
		if err := c.opts.Store.SaveCronSnapshot(snap.GetVersion(), snap.GetJobs()); err != nil {
			c.logger.Printf("[agent] save cron snapshot v%d failed: %v", snap.GetVersion(), err)
			return
		}
		if c.opts.OnCronSnapshot != nil {
			if err := c.opts.OnCronSnapshot(ctx, snap); err != nil {
				c.logger.Printf("[agent] apply cron snapshot v%d failed: %v", snap.GetVersion(), err)
				return
			}
		}
	}
	_ = sendControl(&scv1.AgentControlFrame{
		Payload: &scv1.AgentControlFrame_CronApplied{
			CronApplied: &scv1.CronSyncApplied{
				Version:   snap.GetVersion(),
				JobsCount: int32(len(snap.GetJobs())),
			},
		},
	})
}

func (c *AgentClient) runMetricsLoop(ctx context.Context, teleClient scv1.NodeTelemetryServiceClient, nodeID string, interval time.Duration) {
	for ctx.Err() == nil {
		stream, err := teleClient.ReportMetrics(ctx)
		if err != nil {
			sleepCtx(ctx, 2*time.Second)
			continue
		}

		sendOnce := func() error {
			procs := c.opts.ProcMgr.ListAllProto(ctx)
			report, err := c.opts.Collector.CollectMetrics(ctx, nodeID, procs)
			if err != nil {
				return err
			}
			return stream.Send(report)
		}

		if err := sendOnce(); err != nil {
			_, _ = stream.CloseAndRecv()
			sleepCtx(ctx, 2*time.Second)
			continue
		}

		ticker := time.NewTicker(interval)
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				_, _ = stream.CloseAndRecv()
				return
			case <-ticker.C:
				if err := sendOnce(); err != nil {
					ticker.Stop()
					_, _ = stream.CloseAndRecv()
					goto reconnectMetrics
				}
			}
		}
	reconnectMetrics:
		sleepCtx(ctx, 2*time.Second)
	}
}

func (c *AgentClient) runLogPushLoop(ctx context.Context, teleClient scv1.NodeTelemetryServiceClient) {
	var stream scv1.NodeTelemetryService_PushLogStreamClient
	closeStream := func() {
		if stream != nil {
			_, _ = stream.CloseAndRecv()
			stream = nil
		}
	}
	defer closeStream()

	for {
		select {
		case <-ctx.Done():
			return
		case batch := <-c.logQueue:
			if batch == nil {
				continue
			}
			if stream == nil {
				s, err := teleClient.PushLogStream(ctx)
				if err != nil {
					// Telemetry channel unavailable; drop batch rather than blocking ControlStream.
					continue
				}
				stream = s
			}
			if err := stream.Send(batch); err != nil {
				closeStream()
			}
		}
	}
}

func (c *AgentClient) runOfflineCronSyncLoop(ctx context.Context, teleClient scv1.NodeTelemetryServiceClient, nodeID string) {
	// Immediate flush upon session connect/reconnect.
	c.syncOfflineCronRuns(ctx, teleClient, nodeID)

	ticker := time.NewTicker(c.opts.OfflineSyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.pendingSyncCh:
			c.syncOfflineCronRuns(ctx, teleClient, nodeID)
		case <-ticker.C:
			c.syncOfflineCronRuns(ctx, teleClient, nodeID)
		}
	}
}

func (c *AgentClient) syncOfflineCronRuns(ctx context.Context, teleClient scv1.NodeTelemetryServiceClient, nodeID string) {
	for ctx.Err() == nil {
		reports, err := c.opts.Store.ListPendingRuns(offlineSyncBatchSize)
		if err != nil || len(reports) == 0 {
			return
		}
		resp, err := teleClient.SyncOfflineCronRuns(ctx, &scv1.SyncOfflineCronRunsRequest{
			NodeId:  nodeID,
			Reports: reports,
		})
		if err != nil {
			c.logger.Printf("[agent] sync offline cron runs failed: %v", err)
			return
		}
		acked := resp.GetAckedRunUuids()
		if len(acked) == 0 {
			return
		}
		if err := c.opts.Store.DeletePendingRuns(acked); err != nil {
			c.logger.Printf("[agent] delete acked pending runs failed: %v", err)
			return
		}
		if len(acked) < len(reports) || len(reports) < offlineSyncBatchSize {
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
