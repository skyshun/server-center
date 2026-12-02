package logmgr

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"server-center/pkg/logtail"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

const (
	// DefaultMaxStreams limits concurrent live log tail streams on a single host.
	DefaultMaxStreams = 8
	// DefaultIdleTTL automatically reclaims idle or orphaned tail streams after 30 minutes.
	DefaultIdleTTL = 30 * time.Minute
)

// ErrStreamLimitReached indicates the host has reached its concurrent tail stream quota.
var ErrStreamLimitReached = errors.New("logmgr: max concurrent log tail streams reached")

// LogPathResolver resolves a process's host log file path when LogTailTarget.LogPath is empty.
type LogPathResolver interface {
	ResolveLogPath(ctx context.Context, driverName, programName, stream string) (string, error)
}

// BatchSink receives aggregated protobuf LogBatch frames to enqueue onto the TelemetryStream.
type BatchSink func(batch *scv1.LogBatch)

// Options configures the Agent LogManager.
type Options struct {
	MaxStreams    int
	IdleTTL       time.Duration
	FlushInterval time.Duration
	PollInterval  time.Duration
	Resolver      LogPathResolver
}

type activeStream struct {
	id     string
	tailer *logtail.Tailer
	cancel context.CancelFunc
	done   chan struct{}
}

// Manager manages active on-demand LogTailer streams with concurrency limits and clean teardown.
type Manager struct {
	mu            sync.Mutex
	maxStreams    int
	idleTTL       time.Duration
	flushInterval time.Duration
	pollInterval  time.Duration
	resolver      LogPathResolver
	streams       map[string]*activeStream
}

// New creates a LogManager with safe backpressure and resource caps.
func New(opts Options) *Manager {
	maxStreams := opts.MaxStreams
	if maxStreams <= 0 {
		maxStreams = DefaultMaxStreams
	}
	idleTTL := opts.IdleTTL
	if idleTTL == 0 {
		idleTTL = DefaultIdleTTL
	}
	return &Manager{
		maxStreams:    maxStreams,
		idleTTL:       idleTTL,
		flushInterval: opts.FlushInterval,
		pollInterval:  opts.PollInterval,
		resolver:      opts.Resolver,
		streams:       make(map[string]*activeStream),
	}
}

// ActiveCount returns the number of currently active log tail streams.
func (m *Manager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.streams)
}

// StartStream starts tailing the target log file and forwards batches into sink.
func (m *Manager) StartStream(ctx context.Context, nodeID string, target *scv1.LogTailTarget, sink BatchSink) error {
	if target == nil || strings.TrimSpace(target.GetStreamId()) == "" {
		return errors.New("logmgr: stream_id is required")
	}
	if sink == nil {
		return errors.New("logmgr: batch sink is required")
	}
	streamID := strings.TrimSpace(target.GetStreamId())

	logPath := strings.TrimSpace(target.GetLogPath())
	if logPath == "" {
		if m.resolver == nil {
			return errors.New("logmgr: log_path empty and no resolver configured")
		}
		resolved, err := m.resolver.ResolveLogPath(ctx, target.GetDriver(), target.GetProgramName(), target.GetStreamType())
		if err != nil {
			return fmt.Errorf("resolve log path: %w", err)
		}
		logPath = resolved
	}

	tailLines := int(target.GetTailLines())
	fromEnd := false
	if tailLines < 0 {
		fromEnd = true
		tailLines = 0
	}

	tailer, err := logtail.New(logtail.Config{
		Path:          logPath,
		TailLines:     tailLines,
		FromEnd:       fromEnd,
		FlushInterval: m.flushInterval,
		PollInterval:  m.pollInterval,
		IdleTTL:       m.idleTTL,
	})
	if err != nil {
		return err
	}

	// Reserve slot (replacing an existing stream with the same ID if present).
	m.mu.Lock()
	old := m.streams[streamID]
	if old == nil && len(m.streams) >= m.maxStreams {
		m.mu.Unlock()
		return fmt.Errorf("%w (%d)", ErrStreamLimitReached, m.maxStreams)
	}
	if old != nil {
		delete(m.streams, streamID)
	}
	m.mu.Unlock()

	if old != nil {
		old.cancel()
		<-old.done
	}

	streamCtx, cancel := context.WithCancel(context.Background())
	if err := tailer.Start(streamCtx); err != nil {
		cancel()
		return err
	}

	as := &activeStream{
		id:     streamID,
		tailer: tailer,
		cancel: cancel,
		done:   make(chan struct{}),
	}

	m.mu.Lock()
	if len(m.streams) >= m.maxStreams {
		m.mu.Unlock()
		cancel()
		_ = tailer.Close()
		close(as.done)
		return fmt.Errorf("%w (%d)", ErrStreamLimitReached, m.maxStreams)
	}
	m.streams[streamID] = as
	m.mu.Unlock()

	go m.pump(streamCtx, as, nodeID, sink)
	return nil
}

// StopStream stops an active tail stream by streamID and waits for its file handle to close.
func (m *Manager) StopStream(streamID string) bool {
	streamID = strings.TrimSpace(streamID)
	m.mu.Lock()
	as, ok := m.streams[streamID]
	if ok {
		delete(m.streams, streamID)
	}
	m.mu.Unlock()
	if !ok {
		return false
	}
	as.cancel()
	<-as.done
	return true
}

// StopAll stops all active log tail streams (e.g., on disconnect or Agent shutdown).
func (m *Manager) StopAll() {
	m.mu.Lock()
	all := make([]*activeStream, 0, len(m.streams))
	for id, as := range m.streams {
		all = append(all, as)
		delete(m.streams, id)
	}
	m.mu.Unlock()

	for _, as := range all {
		as.cancel()
	}
	for _, as := range all {
		<-as.done
	}
}

// ExecuteCommand handles COMMAND_ACTION_LOG_TAIL_START and COMMAND_ACTION_LOG_TAIL_STOP.
func (m *Manager) ExecuteCommand(ctx context.Context, nodeID string, req *scv1.CommandRequest, sink BatchSink) *scv1.CommandResult {
	res := &scv1.CommandResult{
		CommandId: req.GetCommandId(),
		TaskId:    req.GetTaskId(),
	}
	target := req.GetLogTarget()
	if target == nil {
		res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
		res.ExitCode = 1
		res.Message = "missing log_target payload"
		return res
	}

	switch req.GetAction() {
	case scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START:
		if err := m.StartStream(ctx, nodeID, target, sink); err != nil {
			res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
			res.ExitCode = 1
			res.Message = err.Error()
			return res
		}
		res.Status = scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED
		res.Message = "ok"
		res.Output = fmt.Sprintf("started log tail stream %s", target.GetStreamId())
		return res

	case scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_STOP:
		stopped := m.StopStream(target.GetStreamId())
		res.Status = scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED
		res.Message = "ok"
		if stopped {
			res.Output = fmt.Sprintf("stopped log tail stream %s", target.GetStreamId())
		} else {
			res.Output = fmt.Sprintf("log tail stream %s already stopped", target.GetStreamId())
		}
		return res

	default:
		res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
		res.ExitCode = 1
		res.Message = fmt.Sprintf("unsupported log action: %s", req.GetAction().String())
		return res
	}
}

func (m *Manager) pump(ctx context.Context, as *activeStream, nodeID string, sink BatchSink) {
	defer func() {
		_ = as.tailer.Close()
		m.mu.Lock()
		if cur, ok := m.streams[as.id]; ok && cur == as {
			delete(m.streams, as.id)
		}
		m.mu.Unlock()
		close(as.done)
	}()

	for {
		batch, ok := as.tailer.Next(ctx)
		if !ok {
			return
		}
		sink(&scv1.LogBatch{
			StreamId:     as.id,
			NodeId:       nodeID,
			Seq:          batch.Seq,
			ProducedMs:   batch.ProducedAt.UnixMilli(),
			Lines:        batch.Lines,
			DroppedLines: batch.DroppedLines,
			Rotated:      batch.Rotated,
			Eof:          batch.EOF,
		})
		if batch.EOF {
			return
		}
	}
}
