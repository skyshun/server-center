package logbroker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"server-center/pkg/crypto"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

// DefaultSubscriberChanSize caps per-browser log SSE buffers at 64 batches.
const DefaultSubscriberChanSize = 64

// CommandSender dispatches LOG_TAIL_START / LOG_TAIL_STOP commands to an online Agent.
type CommandSender interface {
	SendCommand(nodeID string, req *scv1.CommandRequest) error
}

// Target identifies a live log stream source on a specific managed node.
type Target struct {
	NodeID      string
	Driver      string
	ProgramName string
	StreamType  string
	LogPath     string
	TailLines   int32
}

func (t Target) normalizedKey() string {
	stream := strings.ToLower(strings.TrimSpace(t.StreamType))
	if stream == "" {
		stream = "stdout"
	}
	return strings.Join([]string{
		strings.TrimSpace(t.NodeID),
		strings.ToLower(strings.TrimSpace(t.Driver)),
		strings.TrimSpace(t.ProgramName),
		stream,
		strings.TrimSpace(t.LogPath),
	}, "|")
}

type subscriber struct {
	id uint64
	ch chan *scv1.LogBatch
}

type sharedStream struct {
	streamID string
	key      string
	nodeID   string
	target   Target
	subs     map[uint64]*subscriber
	recent   []*scv1.LogBatch // small replay ring (up to 4 batches) for late-joining tabs
}

// Broker coordinates reference-counted multi-browser live log subscriptions:
//   - First subscriber for a source sends COMMAND_ACTION_LOG_TAIL_START to the Agent.
//   - Additional subscribers for the same source share the single upstream stream.
//   - Last subscriber disconnecting sends COMMAND_ACTION_LOG_TAIL_STOP to release Agent handles.
type Broker struct {
	mu         sync.Mutex
	sender     CommandSender
	chanSize   int
	byKey      map[string]*sharedStream
	byStreamID map[string]*sharedStream
	nextSubID  atomic.Uint64
}

// New creates a LogBroker backed by CommandSender.
func New(sender CommandSender, chanSize int) *Broker {
	if chanSize <= 0 {
		chanSize = DefaultSubscriberChanSize
	}
	return &Broker{
		sender:     sender,
		chanSize:   chanSize,
		byKey:      make(map[string]*sharedStream),
		byStreamID: make(map[string]*sharedStream),
	}
}

// Subscribe attaches a browser client to the requested log source and starts upstream tailing on refCount 0 -> 1.
func (b *Broker) Subscribe(_ context.Context, target Target) (<-chan *scv1.LogBatch, func(), error) {
	if strings.TrimSpace(target.NodeID) == "" {
		return nil, nil, errors.New("logbroker: node_id is required")
	}
	if strings.TrimSpace(target.ProgramName) == "" && strings.TrimSpace(target.LogPath) == "" {
		return nil, nil, errors.New("logbroker: program_name or log_path is required")
	}
	if target.StreamType == "" {
		target.StreamType = "stdout"
	}
	if target.TailLines == 0 {
		target.TailLines = 200
	}

	key := target.normalizedKey()
	subID := b.nextSubID.Add(1)
	sub := &subscriber{
		id: subID,
		ch: make(chan *scv1.LogBatch, b.chanSize),
	}

	var startStreamID string
	var needStart bool

	b.mu.Lock()
	ss, exists := b.byKey[key]
	if !exists {
		streamID, err := crypto.GenerateRandomToken("log_", 10)
		if err != nil {
			b.mu.Unlock()
			return nil, nil, err
		}
		ss = &sharedStream{
			streamID: streamID,
			key:      key,
			nodeID:   target.NodeID,
			target:   target,
			subs:     map[uint64]*subscriber{subID: sub},
		}
		b.byKey[key] = ss
		b.byStreamID[streamID] = ss
		startStreamID = streamID
		needStart = true
	} else {
		ss.subs[subID] = sub
		// Replay recent cached batches so a newly attached tab sees immediate context.
		for _, prev := range ss.recent {
			select {
			case sub.ch <- prev:
			default:
			}
		}
	}
	b.mu.Unlock()

	if needStart {
		cmdID, _ := crypto.GenerateRandomToken("cmd_log_start_", 8)
		err := b.sender.SendCommand(target.NodeID, &scv1.CommandRequest{
			CommandId: cmdID,
			Action:    scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_START,
			Target: &scv1.CommandRequest_LogTarget{
				LogTarget: &scv1.LogTailTarget{
					StreamId:    startStreamID,
					Driver:      target.Driver,
					ProgramName: target.ProgramName,
					LogPath:     target.LogPath,
					StreamType:  target.StreamType,
					TailLines:   target.TailLines,
				},
			},
		})
		if err != nil {
			// Roll back if Agent is offline or unreachable.
			b.mu.Lock()
			if cur, ok := b.byStreamID[startStreamID]; ok {
				delete(cur.subs, subID)
				if len(cur.subs) == 0 {
					delete(b.byStreamID, startStreamID)
					delete(b.byKey, key)
				}
			}
			b.mu.Unlock()
			return nil, nil, fmt.Errorf("dispatch START_TAIL to %s: %w", target.NodeID, err)
		}
	}

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			var stopNodeID, stopStreamID string
			b.mu.Lock()
			if cur, ok := b.byKey[key]; ok {
				if s, found := cur.subs[subID]; found {
					delete(cur.subs, subID)
					close(s.ch)
				}
				if len(cur.subs) == 0 {
					delete(b.byKey, key)
					delete(b.byStreamID, cur.streamID)
					stopNodeID = cur.nodeID
					stopStreamID = cur.streamID
				}
			}
			b.mu.Unlock()

			if stopStreamID != "" && b.sender != nil {
				cmdID, _ := crypto.GenerateRandomToken("cmd_log_stop_", 8)
				_ = b.sender.SendCommand(stopNodeID, &scv1.CommandRequest{
					CommandId: cmdID,
					Action:    scv1.CommandAction_COMMAND_ACTION_LOG_TAIL_STOP,
					Target: &scv1.CommandRequest_LogTarget{
						LogTarget: &scv1.LogTailTarget{
							StreamId: stopStreamID,
						},
					},
				})
			}
		})
	}

	return sub.ch, unsub, nil
}

// PublishBatch routes an upstream LogBatch from an Agent to all matching browser subscribers.
func (b *Broker) PublishBatch(batch *scv1.LogBatch) {
	if batch == nil || batch.GetStreamId() == "" {
		return
	}

	b.mu.Lock()
	ss, ok := b.byStreamID[batch.GetStreamId()]
	if !ok {
		b.mu.Unlock()
		return
	}

	// Retain a small recent window (up to 4 non-EOF batches) for late-joining tabs.
	if !batch.GetEof() && len(batch.GetLines()) > 0 {
		ss.recent = append(ss.recent, batch)
		if len(ss.recent) > 4 {
			ss.recent = ss.recent[len(ss.recent)-4:]
		}
	}

	for _, sub := range ss.subs {
		select {
		case sub.ch <- batch:
			continue
		default:
		}
		// Slow browser subscriber: drop oldest buffered batch and push newest without blocking others.
		select {
		case <-sub.ch:
		default:
		}
		select {
		case sub.ch <- batch:
		default:
		}
	}
	b.mu.Unlock()
}

// HandleNodeDisconnect sends an EOF frame and closes all active log streams for nodeID.
func (b *Broker) HandleNodeDisconnect(nodeID string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for streamID, ss := range b.byStreamID {
		if ss.nodeID != nodeID {
			continue
		}
		eofBatch := &scv1.LogBatch{
			StreamId: streamID,
			NodeId:   nodeID,
			Eof:      true,
		}
		for _, sub := range ss.subs {
			select {
			case sub.ch <- eofBatch:
			default:
			}
			close(sub.ch)
		}
		delete(b.byStreamID, streamID)
		delete(b.byKey, ss.key)
	}
}

// ActiveStreamCount returns the number of distinct upstream Agent tail streams currently active.
func (b *Broker) ActiveStreamCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.byStreamID)
}
