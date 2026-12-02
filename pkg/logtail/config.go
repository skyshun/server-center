package logtail

import "time"

const (
	// DefaultTailLines is the default number of historical trailing lines sent on startup.
	DefaultTailLines = 200
	// DefaultMaxLineBytes is the Level-1 single-line hard cap (16 KB).
	DefaultMaxLineBytes = 16 * 1024
	// LineTruncatedSuffix is appended whenever a single line exceeds MaxLineBytes.
	LineTruncatedSuffix = "...[LINE_TRUNCATED]"
	// DefaultFlushInterval is the Level-2 maximum batching latency (100 ms).
	DefaultFlushInterval = 100 * time.Millisecond
	// DefaultBatchMaxBytes is the Level-2 maximum payload size per batch (32 KB).
	DefaultBatchMaxBytes = 32 * 1024
	// DefaultRingCapacity is the Level-3 bounded ring buffer depth (128 batches, ~4 MB max).
	DefaultRingCapacity = 128
	// DefaultPollInterval is the polling cadence for file growth, truncation, and inode rotation.
	DefaultPollInterval = 50 * time.Millisecond
	// DefaultIdleTTL automatically reclaims idle/orphaned tail streams after 30 minutes.
	DefaultIdleTTL = 30 * time.Minute
)

// Config controls LogTailer backpressure, rotation polling, and lifecycle limits.
type Config struct {
	// Path is the log file path on the local host.
	Path string
	// TailLines specifies how many trailing lines to replay on start.
	// When 0 and FromEnd is false, defaults to DefaultTailLines (200).
	// Set FromEnd=true (or TailLines<0) to start reading strictly from current EOF.
	TailLines int
	// FromEnd starts tailing at current EOF without replaying historical lines.
	FromEnd bool
	// MaxLineBytes caps a single line's byte length before truncating with LineTruncatedSuffix.
	MaxLineBytes int
	// FlushInterval is the maximum duration a non-empty batch waits before flushing.
	FlushInterval time.Duration
	// BatchMaxBytes triggers an immediate batch flush once accumulated bytes reach this limit.
	BatchMaxBytes int
	// RingCapacity is the maximum number of batches buffered in memory before dropping oldest batches.
	RingCapacity int
	// PollInterval controls how frequently file growth, copytruncate, and inode rotation are checked.
	PollInterval time.Duration
	// IdleTTL stops the tailer automatically when no new data arrives for this duration.
	// Zero defaults to DefaultIdleTTL (30m); negative disables idle auto-reclaim.
	IdleTTL time.Duration
	// WaitForFile allows Start to wait for Path to be created if it does not yet exist.
	WaitForFile bool
}

func (c Config) withDefaults() Config {
	out := c
	if out.FromEnd || out.TailLines < 0 {
		out.TailLines = 0
	} else if out.TailLines == 0 {
		out.TailLines = DefaultTailLines
	}
	if out.MaxLineBytes <= 0 {
		out.MaxLineBytes = DefaultMaxLineBytes
	}
	if out.FlushInterval <= 0 {
		out.FlushInterval = DefaultFlushInterval
	}
	if out.BatchMaxBytes <= 0 {
		out.BatchMaxBytes = DefaultBatchMaxBytes
	}
	if out.RingCapacity <= 0 {
		out.RingCapacity = DefaultRingCapacity
	}
	if out.PollInterval <= 0 {
		out.PollInterval = DefaultPollInterval
	}
	if out.IdleTTL == 0 {
		out.IdleTTL = DefaultIdleTTL
	}
	return out
}

// Batch is one aggregated unit of log lines emitted by LogTailer.
type Batch struct {
	Seq          uint64    `json:"seq"`
	ProducedAt   time.Time `json:"produced_at"`
	Lines        []string  `json:"lines"`
	DroppedLines uint64    `json:"dropped_lines"`
	Rotated      bool      `json:"rotated"`
	EOF          bool      `json:"eof"`
}
