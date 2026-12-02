package grpcserver

import (
	"context"
	"errors"
	"io"
	"log"
	"maps"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"server-center/center/internal/auth"
	"server-center/center/internal/config"
	"server-center/center/internal/eventhub"
	"server-center/center/internal/logbroker"
	"server-center/center/internal/model"
	"server-center/center/internal/session"
	"server-center/center/internal/store"
	"server-center/pkg/crypto"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

// CronSyncer pushes versioned CronSyncSnapshots to lagging Agents.
type CronSyncer interface {
	SyncNodeIfBehind(ctx context.Context, nodeID string, localCronVersion uint64)
}

// AlertEvaluator evaluates incoming node/metrics/process/cron signals against alert rules.
type AlertEvaluator interface {
	EvaluateNodeOnline(ctx context.Context, node *model.Node)
	EvaluateNodeMetrics(ctx context.Context, node *model.Node, snap model.NodeMetricsSnapshot, procs []model.NodeProcess)
	EvaluateCronRun(ctx context.Context, run *model.CronJobRun)
}

// Server implements both NodeControlServiceServer and NodeTelemetryServiceServer.
type Server struct {
	scv1.UnimplementedNodeControlServiceServer
	scv1.UnimplementedNodeTelemetryServiceServer

	cfg        config.Config
	store      *store.Store
	auth       *auth.Manager
	sessions   *session.Manager
	hub        *eventhub.Hub
	logBroker  *logbroker.Broker
	cronSyncer CronSyncer
	alertEval  AlertEvaluator
	logger     *log.Logger
}

// SetCronSyncer attaches the Center Cron Scheduler so connecting or lagging Agents receive CronSyncSnapshots.
func (s *Server) SetCronSyncer(syncer CronSyncer) {
	s.cronSyncer = syncer
}

// SetAlertEvaluator attaches the AlertEngine to evaluate node, metrics, process, and cron events.
func (s *Server) SetAlertEvaluator(eval AlertEvaluator) {
	s.alertEval = eval
}

// New creates a Center gRPC server implementation wired to store, auth, sessions, eventhub, and logbroker.
func New(
	cfg config.Config,
	st *store.Store,
	authMgr *auth.Manager,
	sessMgr *session.Manager,
	hub *eventhub.Hub,
	broker *logbroker.Broker,
	logger *log.Logger,
) *Server {
	if logger == nil {
		logger = log.Default()
	}
	return &Server{
		cfg:       cfg,
		store:     st,
		auth:      authMgr,
		sessions:  sessMgr,
		hub:       hub,
		logBroker: broker,
		logger:    logger,
	}
}

// RegisterNode authenticates an Agent via existing (node_id, node_secret) or bootstrap_token,
// persists host metadata, and returns a short-lived session JWT.
func (s *Server) RegisterNode(ctx context.Context, req *scv1.RegisterNodeRequest) (*scv1.RegisterNodeResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty register request")
	}

	nowMs := time.Now().UnixMilli()
	hostInfo := req.GetHostInfo()
	hostname := strings.TrimSpace(hostInfo.GetHostname())
	if hostname == "" {
		hostname = "unknown-host"
	}

	var (
		nodeID       string
		issuedSecret string
		secretHash   string
		displayName  = hostname
		labels       = map[string]string{}
	)

	if strings.TrimSpace(req.GetNodeId()) != "" && strings.TrimSpace(req.GetNodeSecret()) != "" {
		existing, err := s.store.GetNode(ctx, req.GetNodeId())
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, status.Error(codes.Unauthenticated, "unknown node_id")
			}
			return nil, status.Errorf(codes.Internal, "lookup node: %v", err)
		}
		if !crypto.VerifySecretHash(req.GetNodeSecret(), existing.SecretHash) {
			return nil, status.Error(codes.Unauthenticated, "invalid node_secret")
		}
		nodeID = existing.ID
		secretHash = existing.SecretHash
		if existing.Name != "" {
			displayName = existing.Name
		}
		maps.Copy(labels, existing.Labels)
		maps.Copy(labels, req.GetLabels())
	} else {
		tok, err := s.store.ValidateAndConsumeBootstrapToken(ctx, req.GetBootstrapToken())
		if err != nil {
			return nil, status.Errorf(codes.Unauthenticated, "bootstrap auth failed: %v", err)
		}
		nodeID, err = crypto.GenerateRandomToken("node_", 10)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "generate node_id: %v", err)
		}
		issuedSecret, err = crypto.GenerateRandomToken("sec_", 24)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "generate node_secret: %v", err)
		}
		secretHash = crypto.HashSecret(issuedSecret)
		maps.Copy(labels, tok.DefaultLabels)
		maps.Copy(labels, req.GetLabels())
	}

	primaryIP := "127.0.0.1"
	if ips := hostInfo.GetIpAddrs(); len(ips) > 0 {
		primaryIP = ips[0]
	}

	osInfo := model.NodeOSInfo{
		OS:              hostInfo.GetOs(),
		Platform:        hostInfo.GetPlatform(),
		PlatformVersion: hostInfo.GetPlatformVersion(),
		KernelVersion:   hostInfo.GetKernelVersion(),
		Arch:            hostInfo.GetArch(),
		CPUCores:        hostInfo.GetCpuCores(),
		MemTotalBytes:   hostInfo.GetMemTotalBytes(),
		DiskTotalBytes:  hostInfo.GetDiskTotalBytes(),
	}

	node := &model.Node{
		ID:              nodeID,
		Name:            displayName,
		Hostname:        hostname,
		PrimaryIP:       primaryIP,
		IPAddrsJSON:     model.MarshalJSONString(hostInfo.GetIpAddrs(), "[]"),
		LabelsJSON:      model.MarshalJSONString(labels, "{}"),
		OSInfoJSON:      model.MarshalJSONString(osInfo, "{}"),
		DriversJSON:     model.MarshalJSONString(hostInfo.GetDrivers(), "[]"),
		AgentVersion:    hostInfo.GetAgentVersion(),
		SecretHash:      secretHash,
		Status:          model.NodeStatusOnline,
		CronVersion:     req.GetLocalCronVersion(),
		LastHeartbeatAt: nowMs,
		UpdatedAt:       time.Now(),
	}
	if err := s.store.UpsertNode(ctx, node); err != nil {
		return nil, status.Errorf(codes.Internal, "persist node: %v", err)
	}
	node.Hydrate()

	sessionJWT, err := s.auth.IssueAgentToken(nodeID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "issue session jwt: %v", err)
	}

	s.hub.Publish("node.online", node)
	if s.alertEval != nil {
		nodeCopy := *node
		go s.alertEval.EvaluateNodeOnline(context.Background(), &nodeCopy)
	}

	centerCronVer, _ := s.store.GetGlobalCronVersion(ctx)

	return &scv1.RegisterNodeResponse{
		NodeId:            nodeID,
		NodeSecret:        issuedSecret,
		SessionJwt:        sessionJWT,
		HeartbeatSec:      int32(s.cfg.Heartbeat.IntervalSec),
		MetricsSec:        int32(s.cfg.Heartbeat.MetricsSec),
		CenterCronVersion: centerCronVer,
		ServerUnixMs:      nowMs,
	}, nil
}

// ControlStream maintains the high-priority bidirectional control channel per online Agent.
func (s *Server) ControlStream(stream scv1.NodeControlService_ControlStreamServer) error {
	nodeID, err := s.authenticateAgent(stream.Context())
	if err != nil {
		return err
	}

	sessCtx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	sid := s.sessions.Register(nodeID, stream, cancel)
	defer func() {
		s.sessions.Unregister(nodeID, sid)
		if !s.sessions.IsOnline(nodeID) {
			s.logBroker.HandleNodeDisconnect(nodeID)
		}
	}()

	// Proactively sync cron snapshot if this node's persisted cron_version lags Center.
	if s.cronSyncer != nil {
		if n, nErr := s.store.GetNode(sessCtx, nodeID); nErr == nil {
			go s.cronSyncer.SyncNodeIfBehind(sessCtx, nodeID, n.CronVersion)
		}
	}

	for {
		frame, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(sessCtx.Err(), context.Canceled) {
				return nil
			}
			return err
		}

		switch payload := frame.Payload.(type) {
		case *scv1.AgentControlFrame_Heartbeat:
			hb := payload.Heartbeat
			nowMs := time.Now().UnixMilli()
			_ = s.store.UpdateNodeHeartbeat(
				sessCtx,
				nodeID,
				nowMs,
				hb.GetAgentRssBytes(),
				hb.GetLoad1(),
				hb.GetRunningProcs(),
				hb.GetAgentUptimeSec(),
				hb.GetLocalCronVersion(),
			)
			if sendErr := s.sessions.SendFrame(nodeID, &scv1.CenterControlFrame{
				TimestampMs: nowMs,
				Payload: &scv1.CenterControlFrame_HeartbeatPong{
					HeartbeatPong: &scv1.HeartbeatPong{
						Seq:          hb.GetSeq(),
						ServerUnixMs: nowMs,
					},
				},
			}); sendErr != nil {
				return sendErr
			}
			s.hub.Publish("node.heartbeat", map[string]any{
				"node_id":            nodeID,
				"seq":                hb.GetSeq(),
				"status":             model.NodeStatusOnline,
				"last_heartbeat":     nowMs,
				"agent_rss_bytes":    hb.GetAgentRssBytes(),
				"load1":              hb.GetLoad1(),
				"running_procs":      hb.GetRunningProcs(),
				"active_cron_runs":   hb.GetActiveCronRuns(),
				"local_cron_version": hb.GetLocalCronVersion(),
				"agent_uptime_sec":   hb.GetAgentUptimeSec(),
			})
			if s.cronSyncer != nil {
				go s.cronSyncer.SyncNodeIfBehind(sessCtx, nodeID, hb.GetLocalCronVersion())
			}

		case *scv1.AgentControlFrame_CommandAck:
			s.sessions.HandleCommandAck(sessCtx, nodeID, payload.CommandAck)

		case *scv1.AgentControlFrame_CommandResult:
			s.sessions.HandleCommandResult(sessCtx, nodeID, payload.CommandResult)

		case *scv1.AgentControlFrame_CronApplied:
			applied := payload.CronApplied
			_ = s.store.UpdateNodeCronVersion(sessCtx, nodeID, applied.GetVersion())
			s.hub.Publish("node.cron_synced", map[string]any{
				"node_id":    nodeID,
				"version":    applied.GetVersion(),
				"jobs_count": applied.GetJobsCount(),
			})

		case *scv1.AgentControlFrame_CronReport:
			rep := payload.CronReport
			if rep != nil && rep.GetRunUuid() != "" {
				runModel := protoCronRunToModel(nodeID, rep)
				if err := s.store.UpsertCronRun(sessCtx, runModel); err == nil {
					s.hub.Publish("cron.run.updated", runModel)
					if s.alertEval != nil {
						runCopy := *runModel
						go s.alertEval.EvaluateCronRun(context.Background(), &runCopy)
					}
				}
			}
		}
	}
}

// ReportMetrics receives periodic host resource metrics and managed process snapshots.
func (s *Server) ReportMetrics(stream scv1.NodeTelemetryService_ReportMetricsServer) error {
	nodeID, err := s.authenticateAgent(stream.Context())
	if err != nil {
		return err
	}

	for {
		rep, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return stream.SendAndClose(&scv1.TelemetryAck{Ok: true, Message: "metrics closed"})
			}
			return err
		}

		snap := model.NodeMetricsSnapshot{
			CollectedAtMs: rep.GetCollectedAtMs(),
			CPUUsagePct:   rep.GetCpuUsagePct(),
			MemUsagePct:   rep.GetMemUsagePct(),
			MemUsedBytes:  rep.GetMemUsedBytes(),
			DiskUsagePct:  rep.GetDiskUsagePct(),
			DiskUsedBytes: rep.GetDiskUsedBytes(),
			Load1:         rep.GetLoad1(),
			Load5:         rep.GetLoad5(),
			Load15:        rep.GetLoad15(),
			NetRxBytesSec: rep.GetNetRxBytesSec(),
			NetTxBytesSec: rep.GetNetTxBytesSec(),
		}

		var runningCount int32
		procs := session.ProtoProcessesToModel(nodeID, rep.GetProcesses())
		for _, p := range procs {
			if p.State == "RUNNING" {
				runningCount++
			}
		}
		snap.RunningProcs = runningCount

		_ = s.store.UpdateNodeMetrics(stream.Context(), nodeID, snap)
		if rep.GetProcesses() != nil {
			_ = s.store.ReplaceNodeProcesses(stream.Context(), nodeID, procs)
		}

		s.hub.Publish("node.metrics", map[string]any{
			"node_id":   nodeID,
			"metrics":   snap,
			"processes": procs,
		})
		if s.alertEval != nil {
			if node, nErr := s.store.GetNode(stream.Context(), nodeID); nErr == nil {
				procsCopy := append([]model.NodeProcess(nil), procs...)
				snapCopy := snap
				go s.alertEval.EvaluateNodeMetrics(context.Background(), node, snapCopy, procsCopy)
			}
		}
	}
}

// PushLogStream receives rate-limited log batches from Agents and fans them out via LogBroker.
func (s *Server) PushLogStream(stream scv1.NodeTelemetryService_PushLogStreamServer) error {
	nodeID, err := s.authenticateAgent(stream.Context())
	if err != nil {
		return err
	}

	for {
		batch, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return stream.SendAndClose(&scv1.TelemetryAck{Ok: true, Message: "log stream closed"})
			}
			return err
		}
		if batch.NodeId == "" {
			batch.NodeId = nodeID
		}
		s.logBroker.PublishBatch(batch)
	}
}

// SyncOfflineCronRuns idempotently archives offline cron execution reports by run_uuid.
func (s *Server) SyncOfflineCronRuns(ctx context.Context, req *scv1.SyncOfflineCronRunsRequest) (*scv1.SyncOfflineCronRunsResponse, error) {
	nodeID, err := s.authenticateAgent(ctx)
	if err != nil {
		return nil, err
	}
	acked := make([]string, 0, len(req.GetReports()))
	for _, rep := range req.GetReports() {
		if rep == nil || rep.GetRunUuid() == "" {
			continue
		}
		runModel := protoCronRunToModel(nodeID, rep)
		if err := s.store.UpsertCronRun(ctx, runModel); err == nil {
			acked = append(acked, rep.GetRunUuid())
			if s.alertEval != nil {
				runCopy := *runModel
				go s.alertEval.EvaluateCronRun(context.Background(), &runCopy)
			}
		}
	}
	if len(acked) > 0 {
		s.hub.Publish("cron.runs.synced", map[string]any{
			"node_id":   nodeID,
			"count":     len(acked),
			"run_uuids": acked,
		})
	}
	return &scv1.SyncOfflineCronRunsResponse{AckedRunUuids: acked}, nil
}

func (s *Server) authenticateAgent(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "missing gRPC metadata")
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return "", status.Error(codes.Unauthenticated, "missing authorization token")
	}
	claims, err := s.auth.VerifyAgentToken(vals[0])
	if err != nil {
		return "", status.Errorf(codes.Unauthenticated, "invalid agent session token: %v", err)
	}
	return claims.NodeID, nil
}

func protoCronRunToModel(nodeID string, rep *scv1.CronExecutionReport) *model.CronJobRun {
	dur := int64(0)
	if rep.GetEndedAtMs() >= rep.GetStartedAtMs() && rep.GetStartedAtMs() > 0 {
		dur = rep.GetEndedAtMs() - rep.GetStartedAtMs()
	}
	return &model.CronJobRun{
		RunUUID:     rep.GetRunUuid(),
		JobID:       rep.GetJobId(),
		NodeID:      nodeID,
		TriggerType: rep.GetTriggerType(),
		Status:      rep.GetStatus(),
		ExitCode:    rep.GetExitCode(),
		StartedAtMs: rep.GetStartedAtMs(),
		EndedAtMs:   rep.GetEndedAtMs(),
		DurationMs:  dur,
		OutputTail:  rep.GetOutputTail(),
		ErrorMsg:    rep.GetErrorMsg(),
	}
}
