package queuedriver

import (
	"context"
	"time"
)

// Supported queue key layout presets.
const (
	LayoutPlainList    = "plain_list"
	LayoutLaravelRedis = "laravel_redis"
	LayoutBullMQ       = "bullmq"
	LayoutRedisStream  = "redis_stream"
)

// QueueStats summarizes real-time depth and throughput metrics for a single logical queue.
type QueueStats struct {
	QueueName       string  `json:"queue_name"`
	Layout          string  `json:"layout,omitempty"`
	ReadyCount      int64   `json:"ready_count"`       // 待消费积压数
	DelayedCount    int64   `json:"delayed_count"`     // 延迟队列消息数 (如 ZSet)
	ReservedCount   int64   `json:"reserved_count"`    // 处理中未 Ack 数
	DeadLetterCount int64   `json:"dead_letter_count"` // 死信积压数
	ConsumeRateSec  float64 `json:"consume_rate_sec"`  // 基于滑动窗口计算的每秒消费速率
	DelayedKey      string  `json:"delayed_key,omitempty"`
	ReservedKey     string  `json:"reserved_key,omitempty"`
	DeadLetterKey   string  `json:"dead_letter_key,omitempty"`
}

// RawMessage represents a single inspected message before PayloadDecoder formatting.
type RawMessage struct {
	ID         string            `json:"id"`           // 消息唯一标识或内容指纹/Stream ID
	Queue      string            `json:"queue"`        // 来源队列键名
	Payload    []byte            `json:"payload"`      // 原始字节流，交由 PayloadDecoder 管道解码展示
	ScoreOrETA int64             `json:"score_or_eta"` // 延迟队列到期时间戳
	Attempts   int               `json:"attempts"`
	Headers    map[string]string `json:"headers,omitempty"`
	EnqueuedAt *time.Time        `json:"enqueued_at,omitempty"`
}

// ReplayResult reports atomic dead-letter replay execution counts.
type ReplayResult struct {
	Requested int `json:"requested"`
	Replayed  int `json:"replayed"`
	Skipped   int `json:"skipped"`
}

// QueueDriver is maintained centrally by Control Center with a persistent connection pool to the broker.
type QueueDriver interface {
	Type() string
	Ping(ctx context.Context) error
	Close() error

	// ListQueueStats discovers or filters queues matching pattern and returns live depth/rate metrics.
	ListQueueStats(ctx context.Context, pattern string) ([]QueueStats, error)

	// PeekReady / PeekDelayed / PeekDeadLetters inspect messages losslessly without popping consumers' work.
	PeekReady(ctx context.Context, queue string, offset, limit int64) ([]RawMessage, error)
	PeekDelayed(ctx context.Context, delayedQueue string, offset, limit int64) ([]RawMessage, error)
	PeekDeadLetters(ctx context.Context, dlq string, offset, limit int64) ([]RawMessage, error)

	// ReplayDeadLetters atomically replays selected (or up to batchLimit) dead letters back to targetQueue.
	ReplayDeadLetters(ctx context.Context, dlq, targetQueue string, msgIDs []string, batchLimit int) (ReplayResult, error)

	// DeleteDeadLetters atomically deletes confirmed obsolete dead-letter messages.
	DeleteDeadLetters(ctx context.Context, dlq string, msgIDs []string) (int, error)

	// PurgeQueue removes all messages in a queue and returns the purged count (requires upper-layer async task + double confirm + audit).
	PurgeQueue(ctx context.Context, queue string) (int64, error)
}
