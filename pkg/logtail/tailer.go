package logtail

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

const readChunkSize = 32 * 1024

// Tailer streams lines from a host log file with 3-tier backpressure
// (per-line cap, time/size batching, bounded drop-oldest ring) and transparent
// logrotate (inode replacement + copytruncate) following.
type Tailer struct {
	cfg     Config
	ring    *RingBuffer
	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	runErr  error
	started bool
}

// New creates a new Tailer configured with cfg (missing fields receive safe defaults).
func New(cfg Config) (*Tailer, error) {
	if strings.TrimSpace(cfg.Path) == "" {
		return nil, errors.New("logtail: path is required")
	}
	resolved := cfg.withDefaults()
	return &Tailer{
		cfg:  resolved,
		ring: NewRingBuffer(resolved.RingCapacity),
	}, nil
}

// Start opens the log file (or waits for it if WaitForFile is true) and launches the background
// reader goroutine. Calling Start more than once returns an error.
func (t *Tailer) Start(ctx context.Context) error {
	t.mu.Lock()
	if t.started {
		t.mu.Unlock()
		return errors.New("logtail: tailer already started")
	}

	var initialFile *os.File
	var initialOffset int64
	if !t.cfg.WaitForFile {
		f, err := openForTail(t.cfg.Path)
		if err != nil {
			t.mu.Unlock()
			return fmt.Errorf("logtail open %s: %w", t.cfg.Path, err)
		}
		off, err := seekTailLines(f, t.cfg.TailLines, t.cfg.MaxLineBytes)
		if err != nil {
			_ = f.Close()
			t.mu.Unlock()
			return fmt.Errorf("logtail seek %s: %w", t.cfg.Path, err)
		}
		initialFile = f
		initialOffset = off
	}

	runCtx, cancel := context.WithCancel(ctx)
	t.cancel = cancel
	t.done = make(chan struct{})
	t.started = true
	t.mu.Unlock()

	go t.run(runCtx, initialFile, initialOffset)
	return nil
}

// Next returns the next aggregated Batch from the ring buffer, blocking until one is ready,
// the tailer terminates and drains, or ctx is canceled.
func (t *Tailer) Next(ctx context.Context) (Batch, bool) {
	return t.ring.Pop(ctx)
}

// Ring returns the underlying bounded ring buffer for inspection or non-blocking reads.
func (t *Tailer) Ring() *RingBuffer {
	return t.ring
}

// DroppedTotal returns the cumulative number of lines dropped due to ring overflow.
func (t *Tailer) DroppedTotal() uint64 {
	return t.ring.TotalDropped()
}

// Close stops the background tailer goroutine and waits for it to release file handles.
func (t *Tailer) Close() error {
	t.mu.Lock()
	cancel := t.cancel
	done := t.done
	t.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	t.mu.Lock()
	err := t.runErr
	t.mu.Unlock()
	return err
}

type lineAccumulator struct {
	maxLineBytes int
	partial      []byte
	truncated    bool
}

func newLineAccumulator(maxLineBytes int) *lineAccumulator {
	return &lineAccumulator{
		maxLineBytes: maxLineBytes,
		partial:      make([]byte, 0, min(maxLineBytes+1, 4096)),
	}
}

func (a *lineAccumulator) reset() {
	a.partial = a.partial[:0]
	a.truncated = false
}

// feed processes raw file bytes and invokes onLine for every complete newline-terminated line.
func (a *lineAccumulator) feed(chunk []byte, onLine func(string)) {
	for len(chunk) > 0 {
		idx := bytes.IndexByte(chunk, '\n')
		if idx < 0 {
			a.appendFragment(chunk)
			return
		}
		a.appendFragment(chunk[:idx])
		onLine(a.finishLine())
		chunk = chunk[idx+1:]
	}
}

func (a *lineAccumulator) appendFragment(seg []byte) {
	if a.truncated || len(seg) == 0 {
		return
	}
	limit := a.maxLineBytes + 1 // allow 1 extra byte for possible trailing '\r' before '\n'
	remaining := limit - len(a.partial)
	if len(seg) > remaining {
		a.partial = append(a.partial, seg[:remaining]...)
		if len(a.partial) > a.maxLineBytes {
			a.partial = a.partial[:a.maxLineBytes]
		}
		a.truncated = true
		return
	}
	a.partial = append(a.partial, seg...)
}

func (a *lineAccumulator) finishLine() string {
	defer a.reset()
	if !a.truncated {
		if n := len(a.partial); n > 0 && a.partial[n-1] == '\r' {
			a.partial = a.partial[:n-1]
		}
		if len(a.partial) > a.maxLineBytes {
			a.partial = a.partial[:a.maxLineBytes]
			a.truncated = true
		}
	}
	if a.truncated {
		return string(a.partial) + LineTruncatedSuffix
	}
	return string(a.partial)
}

type batcher struct {
	ring           *RingBuffer
	batchMaxBytes  int
	lines          []string
	bytes          int
	pendingRotated bool
	seq            uint64
}

func (b *batcher) addLine(line string) {
	lineSize := len(line) + 1
	if len(b.lines) > 0 && b.bytes+lineSize > b.batchMaxBytes {
		b.flush(false)
	}
	b.lines = append(b.lines, line)
	b.bytes += lineSize
	if b.bytes >= b.batchMaxBytes {
		b.flush(false)
	}
}

func (b *batcher) markRotated() {
	b.pendingRotated = true
}

func (b *batcher) flush(eof bool) {
	if len(b.lines) == 0 && !b.pendingRotated && !eof {
		return
	}
	b.seq++
	linesCopy := make([]string, len(b.lines))
	copy(linesCopy, b.lines)
	b.ring.Push(Batch{
		Seq:        b.seq,
		ProducedAt: time.Now(),
		Lines:      linesCopy,
		Rotated:    b.pendingRotated,
		EOF:        eof,
	})
	b.lines = b.lines[:0]
	b.bytes = 0
	b.pendingRotated = false
}

func (t *Tailer) run(ctx context.Context, file *os.File, offset int64) {
	defer func() {
		if file != nil {
			_ = file.Close()
		}
		t.ring.Close()
		close(t.done)
	}()

	acc := newLineAccumulator(t.cfg.MaxLineBytes)
	bat := &batcher{
		ring:          t.ring,
		batchMaxBytes: t.cfg.BatchMaxBytes,
	}
	readBuf := make([]byte, readChunkSize)
	lastActivity := time.Now()

	readAvailable := func() bool {
		if file == nil {
			return false
		}
		var readAny bool
		for {
			n, err := file.Read(readBuf)
			if n > 0 {
				offset += int64(n)
				readAny = true
				lastActivity = time.Now()
				acc.feed(readBuf[:n], bat.addLine)
			}
			if err != nil {
				break
			}
		}
		return readAny
	}

	// Wait for file creation if WaitForFile was enabled.
	if file == nil {
		waitTicker := time.NewTicker(t.cfg.PollInterval)
		defer waitTicker.Stop()
		for file == nil {
			f, err := openForTail(t.cfg.Path)
			if err == nil {
				off, seekErr := seekTailLines(f, t.cfg.TailLines, t.cfg.MaxLineBytes)
				if seekErr != nil {
					_ = f.Close()
				} else {
					file = f
					offset = off
					lastActivity = time.Now()
					break
				}
			}
			select {
			case <-ctx.Done():
				bat.flush(true)
				return
			case <-waitTicker.C:
				if t.cfg.IdleTTL > 0 && time.Since(lastActivity) >= t.cfg.IdleTTL {
					bat.flush(true)
					return
				}
			}
		}
	}

	// Initial replay read from initialOffset to EOF.
	readAvailable()
	bat.flush(false)

	pollTicker := time.NewTicker(t.cfg.PollInterval)
	defer pollTicker.Stop()

	flushTicker := time.NewTicker(t.cfg.FlushInterval)
	defer flushTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			readAvailable()
			bat.flush(true)
			return

		case <-flushTicker.C:
			bat.flush(false)

		case <-pollTicker.C:
			readAvailable()

			// Check truncation (copytruncate) and inode/file replacement (rename + create).
			openInfo, statErr := file.Stat()
			if statErr == nil && openInfo.Size() < offset {
				// copytruncate detected: seek back to start of same handle.
				if _, seekErr := file.Seek(0, io.SeekStart); seekErr == nil {
					offset = 0
					acc.reset()
					bat.markRotated()
					lastActivity = time.Now()
					readAvailable()
				}
			}

			pathInfo, pathErr := os.Stat(t.cfg.Path)
			if pathErr == nil && statErr == nil && !os.SameFile(openInfo, pathInfo) {
				// Drain any final lines written to the rotated-out old handle before switching.
				readAvailable()
				newFile, openErr := openForTail(t.cfg.Path)
				if openErr == nil {
					_ = file.Close()
					file = newFile
					offset = 0
					acc.reset()
					bat.markRotated()
					lastActivity = time.Now()
					readAvailable()
				}
			}

			if t.cfg.IdleTTL > 0 && time.Since(lastActivity) >= t.cfg.IdleTTL {
				bat.flush(true)
				return
			}
		}
	}
}

// seekTailLines locates the starting byte offset of the last n lines without loading
// the full file into memory, and seeks f to that offset.
func seekTailLines(f *os.File, n int, maxLineBytes int) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	if n <= 0 || size == 0 {
		return f.Seek(size, io.SeekStart)
	}

	// Bound maximum backward scan bytes to protect against multi-GB single-line files.
	maxScan := int64(n+1) * int64(maxLineBytes+64)
	if maxScan < 1024*1024 {
		maxScan = 1024 * 1024
	}
	minOffset := int64(0)
	if size > maxScan {
		minOffset = size - maxScan
	}

	const chunkSize = 32 * 1024
	buf := make([]byte, chunkSize)
	pos := size
	linesFound := 0
	skipTrailingNewline := true
	startOffset := minOffset

	for pos > minOffset {
		toRead := int64(chunkSize)
		if pos-toRead < minOffset {
			toRead = pos - minOffset
		}
		pos -= toRead
		readN, err := f.ReadAt(buf[:toRead], pos)
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}
		chunk := buf[:readN]
		for i := len(chunk) - 1; i >= 0; i-- {
			if chunk[i] == '\n' {
				if skipTrailingNewline && pos+int64(i) == size-1 {
					skipTrailingNewline = false
					continue
				}
				skipTrailingNewline = false
				linesFound++
				if linesFound == n {
					startOffset = pos + int64(i) + 1
					return f.Seek(startOffset, io.SeekStart)
				}
			} else {
				skipTrailingNewline = false
			}
		}
	}

	return f.Seek(startOffset, io.SeekStart)
}
