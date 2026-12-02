package boltstore

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
	bbolterrors "go.etcd.io/bbolt/errors"
	"google.golang.org/protobuf/proto"

	scv1 "server-center/proto/gen/go/servercenter/v1"
)

var (
	bucketMeta         = []byte("meta")
	bucketCronJobs     = []byte("cron_jobs")
	bucketPendingRuns  = []byte("pending_runs")
	bucketExecutedCmds = []byte("executed_cmds")

	keyNodeIdentity = []byte("node_identity")
	keyCronVersion  = []byte("cron_version")
)

const (
	// DefaultCommandTTL is the 24-hour retention window for command idempotency records.
	DefaultCommandTTL = 24 * time.Hour
	// MaxPendingRuns caps offline cron execution records stored locally in bbolt.
	MaxPendingRuns = 5000
)

// NodeIdentity stores the persistent Agent node ID and per-node authentication secret.
type NodeIdentity struct {
	NodeID     string `json:"node_id"`
	NodeSecret string `json:"node_secret"`
}

// CommandRecord represents one idempotent command execution entry in executed_cmds.
type CommandRecord struct {
	CommandID   string             `json:"command_id"`
	Status      scv1.CommandStatus `json:"status"`
	ResultBytes []byte             `json:"result_bytes,omitempty"`
	UpdatedAt   int64              `json:"updated_at"`
	ExpireAt    int64              `json:"expire_at"`
}

// DecodeResult unmarshals the cached protobuf CommandResult if present.
func (r *CommandRecord) DecodeResult() (*scv1.CommandResult, error) {
	if r == nil || len(r.ResultBytes) == 0 {
		return nil, nil
	}
	var res scv1.CommandResult
	if err := proto.Unmarshal(r.ResultBytes, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

// Store wraps bbolt for Agent's local autonomous state:
// node identity, cron snapshots, offline pending cron runs, and 24h command idempotency cache.
type Store struct {
	db             *bolt.DB
	maxPendingRuns int
}

// Open opens (or creates) the bbolt database at path with mode 0600 and initializes all buckets.
func Open(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("boltstore: db path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("boltstore mkdir: %w", err)
	}

	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("boltstore open %s: %w", path, err)
	}

	if err := db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bucketMeta, bucketCronJobs, bucketPendingRuns, bucketExecutedCmds} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("boltstore init buckets: %w", err)
	}

	return &Store{
		db:             db,
		maxPendingRuns: MaxPendingRuns,
	}, nil
}

// Close closes the underlying bbolt database.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// GetIdentity loads the stored node identity, returning zero NodeIdentity if not yet registered.
func (s *Store) GetIdentity() (NodeIdentity, error) {
	var id NodeIdentity
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(bucketMeta).Get(keyNodeIdentity)
		if len(raw) == 0 {
			return nil
		}
		return json.Unmarshal(raw, &id)
	})
	return id, err
}

// SaveIdentity atomically persists node_id and node_secret.
func (s *Store) SaveIdentity(id NodeIdentity) error {
	raw, err := json.Marshal(id)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketMeta).Put(keyNodeIdentity, raw)
	})
}

// GetCronVersion returns the locally applied cron snapshot version (0 if none).
func (s *Store) GetCronVersion() (uint64, error) {
	var ver uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(bucketMeta).Get(keyCronVersion)
		if len(raw) == 8 {
			ver = binary.BigEndian.Uint64(raw)
		}
		return nil
	})
	return ver, err
}

// SaveCronSnapshot atomically replaces the local cron_jobs bucket and updates cron_version.
func (s *Store) SaveCronSnapshot(version uint64, jobs []*scv1.CronJobSpec) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		if err := tx.DeleteBucket(bucketCronJobs); err != nil && !errors.Is(err, bbolterrors.ErrBucketNotFound) {
			return err
		}
		b, err := tx.CreateBucket(bucketCronJobs)
		if err != nil {
			return err
		}
		var key [8]byte
		for _, job := range jobs {
			if job == nil {
				continue
			}
			binary.BigEndian.PutUint64(key[:], job.JobId)
			data, err := proto.Marshal(job)
			if err != nil {
				return fmt.Errorf("marshal cron job %d: %w", job.JobId, err)
			}
			if err := b.Put(key[:], data); err != nil {
				return err
			}
		}

		var verBuf [8]byte
		binary.BigEndian.PutUint64(verBuf[:], version)
		return tx.Bucket(bucketMeta).Put(keyCronVersion, verBuf[:])
	})
}

// LoadCronSnapshot returns the stored cron snapshot version and all persisted CronJobSpecs.
func (s *Store) LoadCronSnapshot() (uint64, []*scv1.CronJobSpec, error) {
	var ver uint64
	var jobs []*scv1.CronJobSpec
	err := s.db.View(func(tx *bolt.Tx) error {
		if raw := tx.Bucket(bucketMeta).Get(keyCronVersion); len(raw) == 8 {
			ver = binary.BigEndian.Uint64(raw)
		}
		b := tx.Bucket(bucketCronJobs)
		return b.ForEach(func(_, v []byte) error {
			var spec scv1.CronJobSpec
			if err := proto.Unmarshal(v, &spec); err != nil {
				return err
			}
			jobs = append(jobs, &spec)
			return nil
		})
	})
	return ver, jobs, err
}

// PutPendingRun stores an offline cron execution report and enforces the MaxPendingRuns cap
// by evicting the oldest entries first.
func (s *Store) PutPendingRun(report *scv1.CronExecutionReport) error {
	if report == nil || strings.TrimSpace(report.RunUuid) == "" {
		return errors.New("boltstore: report with run_uuid is required")
	}
	data, err := proto.Marshal(report)
	if err != nil {
		return err
	}
	key := makePendingRunKey(report.StartedAtMs, report.RunUuid)

	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketPendingRuns)
		if err := b.Put(key, data); err != nil {
			return err
		}
		maxCap := s.maxPendingRuns
		if maxCap <= 0 {
			maxCap = MaxPendingRuns
		}
		// Count live keys (including uncommitted inserts in this tx) and evict oldest if over limit.
		count := 0
		c := b.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			count++
		}
		excess := count - maxCap
		if excess <= 0 {
			return nil
		}
		for k, _ := c.First(); k != nil && excess > 0; k, _ = c.Next() {
			if err := b.Delete(k); err != nil {
				return err
			}
			excess--
		}
		return nil
	})
}

// ListPendingRuns returns up to limit oldest pending cron execution reports for batch sync.
func (s *Store) ListPendingRuns(limit int) ([]*scv1.CronExecutionReport, error) {
	if limit <= 0 {
		limit = 100
	}
	out := make([]*scv1.CronExecutionReport, 0, min(limit, 100))
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketPendingRuns)
		c := b.Cursor()
		for k, v := c.First(); k != nil && len(out) < limit; k, v = c.Next() {
			var rep scv1.CronExecutionReport
			if err := proto.Unmarshal(v, &rep); err != nil {
				return err
			}
			out = append(out, &rep)
		}
		return nil
	})
	return out, err
}

// CountPendingRuns returns the total number of offline cron execution reports waiting to sync.
func (s *Store) CountPendingRuns() (int, error) {
	var count int
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketPendingRuns)
		c := b.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			count++
		}
		return nil
	})
	return count, err
}

// DeletePendingRuns removes all pending run entries matching the acknowledged run_uuids.
func (s *Store) DeletePendingRuns(runUUIDs []string) error {
	if len(runUUIDs) == 0 {
		return nil
	}
	targets := make(map[string]struct{}, len(runUUIDs))
	for _, id := range runUUIDs {
		targets[id] = struct{}{}
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketPendingRuns)
		var keysToDelete [][]byte
		c := b.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			if len(k) > 9 {
				if _, ok := targets[string(k[9:])]; ok {
					cp := make([]byte, len(k))
					copy(cp, k)
					keysToDelete = append(keysToDelete, cp)
				}
			}
		}
		for _, k := range keysToDelete {
			if err := b.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
}

// TryBeginCommand atomically checks executed_cmds for commandID.
//   - If a non-expired record exists, returns (existing, false, nil) without overwriting.
//   - Otherwise writes a RUNNING marker with ttl and returns (nil, true, nil).
func (s *Store) TryBeginCommand(commandID string, ttl time.Duration) (existing *CommandRecord, claimed bool, err error) {
	commandID = strings.TrimSpace(commandID)
	if commandID == "" {
		return nil, false, errors.New("boltstore: command_id is required")
	}
	if ttl <= 0 {
		ttl = DefaultCommandTTL
	}
	now := time.Now()
	nowMs := now.UnixMilli()

	err = s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketExecutedCmds)
		if raw := b.Get([]byte(commandID)); len(raw) > 0 {
			var rec CommandRecord
			if uErr := json.Unmarshal(raw, &rec); uErr == nil {
				if rec.ExpireAt == 0 || nowMs < rec.ExpireAt {
					existing = &rec
					claimed = false
					return nil
				}
			}
		}

		rec := CommandRecord{
			CommandID: commandID,
			Status:    scv1.CommandStatus_COMMAND_STATUS_RUNNING,
			UpdatedAt: nowMs,
			ExpireAt:  now.Add(ttl).UnixMilli(),
		}
		raw, mErr := json.Marshal(rec)
		if mErr != nil {
			return mErr
		}
		if err := b.Put([]byte(commandID), raw); err != nil {
			return err
		}
		claimed = true
		return nil
	})
	return existing, claimed, err
}

// CompleteCommand persists the terminal CommandResult for commandID with the given TTL.
func (s *Store) CompleteCommand(commandID string, res *scv1.CommandResult, ttl time.Duration) error {
	commandID = strings.TrimSpace(commandID)
	if commandID == "" || res == nil {
		return errors.New("boltstore: command_id and result are required")
	}
	if ttl <= 0 {
		ttl = DefaultCommandTTL
	}
	resBytes, err := proto.Marshal(res)
	if err != nil {
		return err
	}
	now := time.Now()
	rec := CommandRecord{
		CommandID:   commandID,
		Status:      res.Status,
		ResultBytes: resBytes,
		UpdatedAt:   now.UnixMilli(),
		ExpireAt:    now.Add(ttl).UnixMilli(),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketExecutedCmds).Put([]byte(commandID), raw)
	})
}

// GetCommand retrieves a single command record by commandID (or nil if absent).
func (s *Store) GetCommand(commandID string) (*CommandRecord, error) {
	var rec *CommandRecord
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(bucketExecutedCmds).Get([]byte(commandID))
		if len(raw) == 0 {
			return nil
		}
		var r CommandRecord
		if err := json.Unmarshal(raw, &r); err != nil {
			return err
		}
		rec = &r
		return nil
	})
	return rec, err
}

// CleanupExpiredCommands deletes all executed_cmds entries whose ExpireAt <= now.
func (s *Store) CleanupExpiredCommands(now time.Time) (int, error) {
	nowMs := now.UnixMilli()
	var deleted int
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketExecutedCmds)
		var expired [][]byte
		err := b.ForEach(func(k, v []byte) error {
			var rec CommandRecord
			if uErr := json.Unmarshal(v, &rec); uErr != nil || (rec.ExpireAt > 0 && rec.ExpireAt <= nowMs) {
				cp := make([]byte, len(k))
				copy(cp, k)
				expired = append(expired, cp)
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, k := range expired {
			if err := b.Delete(k); err != nil {
				return err
			}
			deleted++
		}
		return nil
	})
	return deleted, err
}

func makePendingRunKey(startedMs int64, runUUID string) []byte {
	if startedMs < 0 {
		startedMs = 0
	}
	key := make([]byte, 9+len(runUUID))
	binary.BigEndian.PutUint64(key[:8], uint64(startedMs))
	key[8] = '_'
	copy(key[9:], runUUID)
	return key
}
