package session

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
	"server-center/pkg/crypto"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

// ErrNodeOffline indicates the target node has no active ControlStream connection.
var ErrNodeOffline = errors.New("session: target node is offline")

type agentSession struct {
	id     uint64
	nodeID string
	stream scv1.NodeControlService_ControlStreamServer
	cancel context.CancelFunc
	sendMu sync.Mutex
}

func (s *agentSession) send(frame *scv1.CenterControlFrame) error {
	if frame.TimestampMs == 0 {
		frame.TimestampMs = time.Now().UnixMilli()
	}
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.stream.Send(frame)
}

// DispatchTarget describes one per-node command inside a parent AsyncTask.
type DispatchTarget struct {
	NodeID     string
	TargetName string
	Request    *scv1.CommandRequest
}

// Manager tracks active Agent ControlStreams, dispatches async tasks, converges CAS results,
// and sweeps stale nodes to OFFLINE after heartbeat timeout.
type Manager struct {
	mu          sync.RWMutex
	store       *store.Store
	hub         *eventhub.Hub
	logger      *log.Logger
	online      map[string]*agentSession
	nextID      atomic.Uint64
	offlineHook func(node *model.Node)
}

// SetNodeOfflineHook registers an optional callback invoked whenever a stale node transitions OFFLINE.
func (m *Manager) SetNodeOfflineHook(fn func(node *model.Node)) {
	m.mu.Lock()
	m.offlineHook = fn
	m.mu.Unlock()
}

// NewManager creates a session Manager wired to Store and EventHub.
func NewManager(st *store.Store, hub *eventhub.Hub, logger *log.Logger) *Manager {
	if logger == nil {
		logger = log.Default()
	}
	return &Manager{
		store:  st,
		hub:    hub,
		logger: logger,
		online: make(map[string]*agentSession),
	}
}

// Register binds a live ControlStream to nodeID, canceling any superseded prior stream.
func (m *Manager) Register(nodeID string, stream scv1.NodeControlService_ControlStreamServer, cancel context.CancelFunc) uint64 {
	sid := m.nextID.Add(1)
	sess := &agentSession{
		id:     sid,
		nodeID: nodeID,
		stream: stream,
		cancel: cancel,
	}

	m.mu.Lock()
	old := m.online[nodeID]
	m.online[nodeID] = sess
	m.mu.Unlock()

	if old != nil && old.cancel != nil {
		old.cancel()
	}
	return sid
}

// Unregister removes nodeID's session only if its sessionID matches (safe against reconnect races).
func (m *Manager) Unregister(nodeID string, sessionID uint64) {
	m.mu.Lock()
	if cur, ok := m.online[nodeID]; ok && cur.id == sessionID {
		delete(m.online, nodeID)
	}
	m.mu.Unlock()
}

// IsOnline reports whether nodeID currently has an active ControlStream.
func (m *Manager) IsOnline(nodeID string) bool {
	m.mu.RLock()
	_, ok := m.online[nodeID]
	m.mu.RUnlock()
	return ok
}

// OnlineCount returns the count of currently connected Agent sessions.
func (m *Manager) OnlineCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.online)
}

// OnlineNodeIDs returns a sorted slice of connected node IDs.
func (m *Manager) OnlineNodeIDs() []string {
	m.mu.RLock()
	out := make([]string, 0, len(m.online))
	for id := range m.online {
		out = append(out, id)
	}
	m.mu.RUnlock()
	sort.Strings(out)
	return out
}

// SendFrame sends an arbitrary CenterControlFrame to an online Agent.
func (m *Manager) SendFrame(nodeID string, frame *scv1.CenterControlFrame) error {
	m.mu.RLock()
	sess := m.online[nodeID]
	m.mu.RUnlock()
	if sess == nil {
		return fmt.Errorf("%w: %s", ErrNodeOffline, nodeID)
	}
	return sess.send(frame)
}

// SendCommand sends a raw CommandRequest over ControlStream (implements logbroker.CommandSender).
func (m *Manager) SendCommand(nodeID string, req *scv1.CommandRequest) error {
	return m.SendFrame(nodeID, &scv1.CenterControlFrame{
		TimestampMs: time.Now().UnixMilli(),
		Payload: &scv1.CenterControlFrame_CommandReq{
			CommandReq: req,
		},
	})
}

// DispatchAsyncTask persists an AsyncTask + items, broadcasts task.created, and dispatches
// CommandRequests asynchronously to each target node (offline targets fail fast via CAS).
func (m *Manager) DispatchAsyncTask(ctx context.Context, action, title, operatorID string, targets []DispatchTarget) (*model.AsyncTask, error) {
	if len(targets) == 0 {
		return nil, errors.New("session: at least one target node is required")
	}
	taskID, err := crypto.GenerateRandomToken("task_", 10)
	if err != nil {
		return nil, err
	}

	task := &model.AsyncTask{
		TaskID:     taskID,
		Action:     action,
		Title:      title,
		OperatorID: operatorID,
		TotalCount: len(targets),
		Status:     model.TaskStatusPending,
		CreatedAt:  time.Now(),
	}
	items := make([]model.AsyncTaskItem, 0, len(targets))
	prepared := make([]DispatchTarget, 0, len(targets))

	for _, t := range targets {
		cmdID := t.Request.GetCommandId()
		if cmdID == "" {
			cmdID, err = crypto.GenerateRandomToken("cmd_", 10)
			if err != nil {
				return nil, err
			}
		}
		t.Request.CommandId = cmdID
		t.Request.TaskId = taskID

		items = append(items, model.AsyncTaskItem{
			CommandID:  cmdID,
			TaskID:     taskID,
			NodeID:     t.NodeID,
			TargetName: t.TargetName,
			Status:     model.TaskStatusPending,
		})
		prepared = append(prepared, t)
	}

	if err := m.store.CreateAsyncTask(ctx, task, items); err != nil {
		return nil, err
	}
	task.Items = items
	m.hub.Publish("task.created", task)

	// Dispatch each target asynchronously so HTTP API returns 202 immediately.
	for _, t := range prepared {
		if err := m.SendCommand(t.NodeID, t.Request); err != nil {
			parent, item, changed, casErr := m.store.UpdateTaskItemCAS(
				ctx,
				t.Request.CommandId,
				model.TaskStatusFailed,
				1,
				err.Error(),
				"",
			)
			if casErr == nil && changed {
				m.publishTaskUpdate(parent, item)
			}
		}
	}

	latest, err := m.store.GetAsyncTask(ctx, taskID)
	if err != nil {
		return task, nil
	}
	return latest, nil
}

// HandleCommandAck processes a RUNNING acknowledgement from an Agent via CAS.
func (m *Manager) HandleCommandAck(ctx context.Context, _ string, ack *scv1.CommandAck) {
	if ack == nil || ack.GetCommandId() == "" {
		return
	}
	parent, item, changed, err := m.store.UpdateTaskItemCAS(
		ctx,
		ack.GetCommandId(),
		model.TaskStatusRunning,
		0,
		ack.GetMessage(),
		"",
	)
	if err != nil || !changed {
		return
	}
	m.publishTaskUpdate(parent, item)
}

// HandleCommandResult reconciles any attached process snapshot and converges the task item via CAS.
func (m *Manager) HandleCommandResult(ctx context.Context, nodeID string, res *scv1.CommandResult) {
	if res == nil || res.GetCommandId() == "" {
		return
	}

	nextStatus := commandStatusToString(res.GetStatus())
	parent, item, changed, err := m.store.UpdateTaskItemCAS(
		ctx,
		res.GetCommandId(),
		nextStatus,
		res.GetExitCode(),
		res.GetMessage(),
		res.GetOutput(),
	)

	shouldSyncProcs := len(res.GetProcesses()) > 0 ||
		(parent != nil && strings.HasPrefix(parent.Action, "PROC_") && nextStatus == model.TaskStatusSucceeded)
	if shouldSyncProcs {
		procs := ProtoProcessesToModel(nodeID, res.GetProcesses())
		if rErr := m.store.ReplaceNodeProcesses(ctx, nodeID, procs); rErr == nil {
			m.hub.Publish("process.updated", map[string]any{
				"node_id":   nodeID,
				"processes": procs,
			})
		}
	}

	if err != nil || !changed {
		return
	}
	// Reconcile stale RUNNING cron_job_runs rows when Agent confirms the run is no longer active on CRON_KILL.
	if parent != nil && parent.Action == "CRON_KILL" && nextStatus == model.TaskStatusFailed &&
		item != nil && strings.HasPrefix(item.TargetName, "cron-run:") &&
		strings.Contains(strings.ToLower(res.GetMessage()), "no active cron run found") {
		runUUID := strings.TrimPrefix(item.TargetName, "cron-run:")
		if existing, rErr := m.store.GetCronRunByUUID(ctx, runUUID); rErr == nil && existing.Status == "RUNNING" {
			nowMs := time.Now().UnixMilli()
			dur := int64(0)
			if existing.StartedAtMs > 0 && nowMs >= existing.StartedAtMs {
				dur = nowMs - existing.StartedAtMs
			}
			reconciled := &model.CronJobRun{
				RunUUID:     existing.RunUUID,
				JobID:       existing.JobID,
				NodeID:      existing.NodeID,
				TriggerType: existing.TriggerType,
				Status:      "KILLED",
				ExitCode:    -1,
				StartedAtMs: existing.StartedAtMs,
				EndedAtMs:   nowMs,
				DurationMs:  dur,
				OutputTail:  existing.OutputTail,
				ErrorMsg:    "run no longer active on agent (reconciled by CRON_KILL)",
			}
			if uErr := m.store.UpsertCronRun(ctx, reconciled); uErr == nil {
				m.hub.Publish("cron.run.updated", reconciled)
			}
		}
	}
	m.publishTaskUpdate(parent, item)
}

// StartOfflineSweeper periodically checks for nodes silent longer than threshold (default 30s),
// marks them OFFLINE in DB, closes stale sessions, invokes onOffline, and broadcasts node.offline SSE.
func (m *Manager) StartOfflineSweeper(ctx context.Context, threshold, interval time.Duration, onOffline func(nodeID string)) {
	if threshold <= 0 {
		threshold = 30 * time.Second
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				cutoffMs := now.Add(-threshold).UnixMilli()
				stale, err := m.store.MarkStaleNodesOffline(ctx, cutoffMs)
				if err != nil {
					m.logger.Printf("[center] offline sweep error: %v", err)
					continue
				}
				for _, node := range stale {
					m.mu.Lock()
					if sess, ok := m.online[node.ID]; ok {
						delete(m.online, node.ID)
						if sess.cancel != nil {
							sess.cancel()
						}
					}
					m.mu.Unlock()

					if onOffline != nil {
						onOffline(node.ID)
					}
					m.mu.RLock()
					hook := m.offlineHook
					m.mu.RUnlock()
					if hook != nil {
						nodeCopy := node
						nodeCopy.Hydrate()
						go hook(&nodeCopy)
					}
					m.hub.Publish("node.offline", map[string]any{
						"node_id":           node.ID,
						"name":              node.Name,
						"status":            model.NodeStatusOffline,
						"last_heartbeat_at": node.LastHeartbeatAt,
					})
				}
			}
		}
	}()
}

func (m *Manager) publishTaskUpdate(parent *model.AsyncTask, item *model.AsyncTaskItem) {
	if parent == nil {
		return
	}
	payload := map[string]any{
		"task": parent,
		"item": item,
	}
	if parent.FinishedAt != nil {
		m.hub.Publish("task.completed", payload)
	} else {
		m.hub.Publish("task.progress", payload)
	}
}

// ProtoProcessesToModel converts protobuf ProcessInfo slices into store NodeProcess rows.
func ProtoProcessesToModel(nodeID string, list []*scv1.ProcessInfo) []model.NodeProcess {
	out := make([]model.NodeProcess, 0, len(list))
	for _, p := range list {
		if p == nil {
			continue
		}
		out = append(out, model.NodeProcess{
			NodeID:        nodeID,
			Driver:        p.GetDriver(),
			Name:          p.GetName(),
			GroupName:     p.GetGroup(),
			State:         processStateToString(p.GetState()),
			PID:           p.GetPid(),
			UptimeSec:     p.GetUptimeSec(),
			CPUPercent:    p.GetCpuPercent(),
			RSSBytes:      p.GetRssBytes(),
			StdoutLogfile: p.GetStdoutLogfile(),
			StderrLogfile: p.GetStderrLogfile(),
			Description:   p.GetDescription(),
		})
	}
	return out
}

func commandStatusToString(st scv1.CommandStatus) string {
	switch st {
	case scv1.CommandStatus_COMMAND_STATUS_RUNNING, scv1.CommandStatus_COMMAND_STATUS_ACCEPTED:
		return model.TaskStatusRunning
	case scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED:
		return model.TaskStatusSucceeded
	case scv1.CommandStatus_COMMAND_STATUS_TIMEOUT:
		return model.TaskStatusTimeout
	default:
		return model.TaskStatusFailed
	}
}

func processStateToString(st scv1.ProcessState) string {
	switch st {
	case scv1.ProcessState_PROCESS_STATE_STOPPED:
		return "STOPPED"
	case scv1.ProcessState_PROCESS_STATE_STARTING:
		return "STARTING"
	case scv1.ProcessState_PROCESS_STATE_RUNNING:
		return "RUNNING"
	case scv1.ProcessState_PROCESS_STATE_BACKOFF:
		return "BACKOFF"
	case scv1.ProcessState_PROCESS_STATE_STOPPING:
		return "STOPPING"
	case scv1.ProcessState_PROCESS_STATE_EXITED:
		return "EXITED"
	case scv1.ProcessState_PROCESS_STATE_FATAL:
		return "FATAL"
	default:
		return "UNKNOWN"
	}
}
