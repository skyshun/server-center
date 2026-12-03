package queue

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"server-center/center/internal/eventhub"
	"server-center/center/internal/model"
	"server-center/center/internal/store"
	"server-center/pkg/crypto"
	"server-center/pkg/decoder"
	"server-center/pkg/queuedriver"
	redisdriver "server-center/pkg/queuedriver/redis"
)

const maskedSecretPlaceholder = "******"

// BacklogEvaluator decouples QueueManager from alertengine for clean testing.
type BacklogEvaluator interface {
	EvaluateQueueBacklog(ctx context.Context, queueName string, depth int64, labels map[string]string)
}

// DriverFactory constructs a concrete QueueDriver from a connection record and decrypted DSN.
type DriverFactory func(conn *model.QueueConnection, plainDSN string) (queuedriver.QueueDriver, error)

// Options configures the centralized QueueManager.
type Options struct {
	Store         *store.Store
	Hub           *eventhub.Hub
	MasterKey     string
	AlertEngine   BacklogEvaluator
	Logger        *log.Logger
	DriverFactory DriverFactory
}

// EnrichedQueueStats augments raw driver QueueStats with matched pipeline config metadata.
type EnrichedQueueStats struct {
	queuedriver.QueueStats
	ConnectionID    uint64   `json:"connection_id"`
	PipelineID      uint64   `json:"pipeline_id,omitempty"`
	DecoderChain    []string `json:"decoder_chain"`
	DLQName         string   `json:"dlq_name,omitempty"`
	DelayedZSetName string   `json:"delayed_zset_name,omitempty"`
}

// DecodedMessage pairs RawMessage metadata with its decoded view (or per-message decode error).
type DecodedMessage struct {
	ID          string               `json:"id"`
	Queue       string               `json:"queue"`
	ScoreOrETA  int64                `json:"score_or_eta,omitempty"`
	Attempts    int                  `json:"attempts,omitempty"`
	Headers     map[string]string    `json:"headers,omitempty"`
	EnqueuedAt  *time.Time           `json:"enqueued_at,omitempty"`
	RawSize     int                  `json:"raw_size"`
	RawBase64   string               `json:"raw_base64"`
	Decoded     *decoder.DecodedView `json:"decoded,omitempty"`
	DecodeError string               `json:"decode_error,omitempty"`
}

// PeekRequest describes a lossless message inspection request.
type PeekRequest struct {
	ConnectionID     uint64
	QueueName        string
	Kind             string // "ready" | "delayed" | "dlq"
	Offset           int64
	Limit            int64
	OverrideDecoders []string
}

// PeekResponse wraps decoded messages along with the resolved Redis key and active decoder chain.
type PeekResponse struct {
	ConnectionID uint64           `json:"connection_id"`
	QueueName    string           `json:"queue_name"`
	ResolvedKey  string           `json:"resolved_key"`
	Kind         string           `json:"kind"`
	DecoderChain []string         `json:"decoder_chain"`
	Offset       int64            `json:"offset"`
	Limit        int64            `json:"limit"`
	Items        []DecodedMessage `json:"items"`
}

// Manager centrally owns QueueDriver connection pools, DSN encryption, PayloadDecoder execution,
// dead-letter operations, and asynchronous queue purges.
type Manager struct {
	store     *store.Store
	hub       *eventhub.Hub
	masterKey string
	alerts    BacklogEvaluator
	logger    *log.Logger
	factory   DriverFactory

	mu      sync.RWMutex
	drivers map[uint64]queuedriver.QueueDriver
}

// NewManager creates a centralized QueueManager.
func NewManager(opts Options) *Manager {
	l := opts.Logger
	if l == nil {
		l = log.Default()
	}
	factory := opts.DriverFactory
	if factory == nil {
		factory = defaultDriverFactory
	}
	return &Manager{
		store:     opts.Store,
		hub:       opts.Hub,
		masterKey: opts.MasterKey,
		alerts:    opts.AlertEngine,
		logger:    l,
		factory:   factory,
		drivers:   make(map[uint64]queuedriver.QueueDriver),
	}
}

func defaultDriverFactory(conn *model.QueueConnection, plainDSN string) (queuedriver.QueueDriver, error) {
	switch strings.ToLower(strings.TrimSpace(conn.Driver)) {
	case "", model.QueueDriverRedis:
		opts := redisdriver.Options{
			DSN:        plainDSN,
			DBIndex:    conn.DBIndex,
			TLSEnabled: conn.TLSEnabled,
			KeyPrefix:  conn.KeyPrefix,
		}
		if conn.Options != nil {
			opts.TLSInsecureSkipVerify = conn.Options.TLSInsecureSkipVerify
			if conn.Options.SSH.Enabled {
				sshCopy := conn.Options.SSH
				opts.SSH = &sshCopy
			}
		}
		return redisdriver.NewDriver(opts)
	default:
		return nil, fmt.Errorf("queue: unsupported driver %q", conn.Driver)
	}
}

// Close closes and removes all cached QueueDriver connection pools.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, drv := range m.drivers {
		_ = drv.Close()
		delete(m.drivers, id)
	}
	return nil
}

// InvalidateConnection closes and evicts the pooled driver for connID (called after update/delete).
func (m *Manager) InvalidateConnection(connID uint64) {
	m.mu.Lock()
	drv, ok := m.drivers[connID]
	if ok {
		delete(m.drivers, connID)
	}
	m.mu.Unlock()
	if ok && drv != nil {
		_ = drv.Close()
	}
}

// EncryptDSN encrypts a plaintext broker DSN using AES-256-GCM.
func (m *Manager) EncryptDSN(plainDSN string) (string, error) {
	plainDSN = strings.TrimSpace(plainDSN)
	if plainDSN == "" {
		return "", errors.New("queue: dsn is required")
	}
	return crypto.EncryptString(m.masterKey, plainDSN)
}

// DecryptDSN decrypts an encrypted broker DSN.
func (m *Manager) DecryptDSN(encrypted string) (string, error) {
	return crypto.DecryptString(m.masterKey, encrypted)
}

// EncryptOptions encrypts structured connection options (including Redis password and SSH credentials) with AES-256-GCM.
func (m *Manager) EncryptOptions(opts model.QueueConnectionOptions) (string, error) {
	raw, err := json.Marshal(opts)
	if err != nil {
		return "", err
	}
	return crypto.EncryptString(m.masterKey, string(raw))
}

// DecryptOptions decrypts structured connection options stored in QueueConnection.EncryptedOptionsJSON.
func (m *Manager) DecryptOptions(encrypted string) (model.QueueConnectionOptions, error) {
	var opts model.QueueConnectionOptions
	if strings.TrimSpace(encrypted) == "" {
		return opts, nil
	}
	plain, err := crypto.DecryptString(m.masterKey, encrypted)
	if err != nil {
		return opts, err
	}
	if err := json.Unmarshal([]byte(plain), &opts); err != nil {
		return opts, err
	}
	return opts, nil
}

// BuildDSNFromParts constructs a properly URL-encoded redis:// or rediss:// URI from discrete fields,
// safely handling passwords containing special characters (@, #, :, /, ?, %).
func BuildDSNFromParts(host string, port int, username, password string, dbIndex int, tlsEnabled bool) string {
	host = strings.TrimSpace(host)
	if port <= 0 {
		port = 6379
	}
	if dbIndex < 0 {
		dbIndex = 0
	}
	scheme := "redis"
	if tlsEnabled {
		scheme = "rediss"
	}
	u := &url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
		Path:   "/" + strconv.Itoa(dbIndex),
	}
	username = strings.TrimSpace(username)
	if password != "" {
		u.User = url.UserPassword(username, password)
	} else if username != "" {
		u.User = url.User(username)
	}
	return u.String()
}

// ParseDSNParts extracts discrete host/port/username/password/db/tls components from a raw Redis DSN.
func ParseDSNParts(rawDSN string, fallbackDB int) (host string, port int, username, password string, dbIndex int, tlsEnabled bool, ok bool) {
	trimmed := strings.TrimSpace(rawDSN)
	if trimmed == "" {
		return "", 0, "", "", fallbackDB, false, false
	}
	candidate := trimmed
	if !strings.Contains(candidate, "://") {
		candidate = "redis://" + candidate
	}
	u, err := url.Parse(candidate)
	if err != nil || u.Hostname() == "" {
		return "", 0, "", "", fallbackDB, false, false
	}
	host = u.Hostname()
	port = 6379
	if pStr := u.Port(); pStr != "" {
		if pNum, err := strconv.Atoi(pStr); err == nil && pNum > 0 {
			port = pNum
		}
	}
	if u.User != nil {
		username = u.User.Username()
		if pw, has := u.User.Password(); has {
			password = pw
		}
	}
	dbIndex = fallbackDB
	if p := strings.Trim(u.Path, "/"); p != "" {
		if dbNum, err := strconv.Atoi(p); err == nil && dbNum >= 0 {
			dbIndex = dbNum
		}
	}
	tlsEnabled = strings.EqualFold(u.Scheme, "rediss")
	return host, port, username, password, dbIndex, tlsEnabled, true
}

// MaskConnectionOptions returns a copy of opts with all secrets replaced by "******".
func MaskConnectionOptions(opts model.QueueConnectionOptions) *model.QueueConnectionOptions {
	cp := opts
	if cp.Password != "" {
		cp.Password = maskedSecretPlaceholder
	}
	if cp.SSH.Password != "" {
		cp.SSH.Password = maskedSecretPlaceholder
	}
	if cp.SSH.PrivateKey != "" {
		cp.SSH.PrivateKey = maskedSecretPlaceholder
	}
	if cp.SSH.Passphrase != "" {
		cp.SSH.Passphrase = maskedSecretPlaceholder
	}
	return &cp
}

// MergeMaskedOptions preserves previously stored plaintext secrets whenever incoming values are empty or "******".
func MergeMaskedOptions(incoming, previous model.QueueConnectionOptions) model.QueueConnectionOptions {
	out := incoming
	if out.Password == "" || out.Password == maskedSecretPlaceholder {
		out.Password = previous.Password
	}
	if out.SSH.Enabled {
		if out.SSH.Port <= 0 {
			if previous.SSH.Port > 0 {
				out.SSH.Port = previous.SSH.Port
			} else {
				out.SSH.Port = 22
			}
		}
		if out.SSH.Password == "" || out.SSH.Password == maskedSecretPlaceholder {
			out.SSH.Password = previous.SSH.Password
		}
		if out.SSH.PrivateKey == "" || out.SSH.PrivateKey == maskedSecretPlaceholder {
			out.SSH.PrivateKey = previous.SSH.PrivateKey
		}
		if out.SSH.Passphrase == "" || out.SSH.Passphrase == maskedSecretPlaceholder {
			out.SSH.Passphrase = previous.SSH.Passphrase
		}
	}
	return out
}

// ValidateConnectionInput validates driver type, DSN syntax, and default decoder names.
func (m *Manager) ValidateConnectionInput(driverType, plainDSN string, dbIndex int, tlsEnabled bool, decoders []string) error {
	return m.ValidateConnectionConfig(driverType, plainDSN, dbIndex, tlsEnabled, model.QueueConnectionOptions{}, decoders)
}

// ValidateConnectionConfig validates driver type, DSN syntax, optional SSH tunnel config, and decoder names.
func (m *Manager) ValidateConnectionConfig(driverType, plainDSN string, dbIndex int, tlsEnabled bool, opts model.QueueConnectionOptions, decoders []string) error {
	driverType = strings.ToLower(strings.TrimSpace(driverType))
	if driverType == "" {
		driverType = model.QueueDriverRedis
	}
	switch driverType {
	case model.QueueDriverRedis:
		if _, err := redisdriver.ParseDSN(plainDSN, dbIndex, tlsEnabled); err != nil {
			return err
		}
		if err := redisdriver.ValidateSSHConfig(opts.SSH); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported queue driver %q (supported: redis)", driverType)
	}
	if _, err := decoder.BuildPipeline(decoders); err != nil {
		return err
	}
	return nil
}

// TestConnection dials and PINGs a broker using temporary credentials/SSH tunnel without persisting state.
func (m *Manager) TestConnection(ctx context.Context, driverType, plainDSN string, dbIndex int, tlsEnabled bool, keyPrefix string, opts model.QueueConnectionOptions) error {
	if err := m.ValidateConnectionConfig(driverType, plainDSN, dbIndex, tlsEnabled, opts, nil); err != nil {
		return err
	}
	conn := &model.QueueConnection{
		Driver:     driverType,
		DBIndex:    dbIndex,
		TLSEnabled: tlsEnabled,
		KeyPrefix:  keyPrefix,
		Options:    &opts,
	}
	drv, err := m.factory(conn, plainDSN)
	if err != nil {
		return err
	}
	defer drv.Close()

	testCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return drv.Ping(testCtx)
}

// ValidatePipelineInput validates queue pattern, layout, and decoder chain names.
func (m *Manager) ValidatePipelineInput(pattern, layout string, chain []string) error {
	if strings.TrimSpace(pattern) == "" {
		return errors.New("queue_pattern is required")
	}
	switch strings.ToLower(strings.TrimSpace(layout)) {
	case "", queuedriver.LayoutPlainList, queuedriver.LayoutLaravelRedis, queuedriver.LayoutBullMQ, queuedriver.LayoutRedisStream:
	default:
		return fmt.Errorf("unsupported queue_layout %q", layout)
	}
	if _, err := decoder.BuildPipeline(chain); err != nil {
		return err
	}
	return nil
}

// HydrateConnectionMasked populates MaskedDSN and masked Options (redacting all secrets as ******) for API responses.
func (m *Manager) HydrateConnectionMasked(conn *model.QueueConnection) {
	if conn == nil {
		return
	}
	conn.Hydrate()
	var plainDSN string
	if conn.EncryptedDSN != "" {
		if plain, err := m.DecryptDSN(conn.EncryptedDSN); err != nil {
			conn.MaskedDSN = maskedSecretPlaceholder
		} else {
			plainDSN = plain
			conn.MaskedDSN = MaskDSN(plain)
		}
	}
	var opts model.QueueConnectionOptions
	if conn.EncryptedOptionsJSON != "" {
		if decOpts, err := m.DecryptOptions(conn.EncryptedOptionsJSON); err == nil {
			opts = decOpts
		}
	}
	// Backfill structured host/port/username/password from DSN for connections created before structured options existed.
	if opts.Host == "" && plainDSN != "" {
		if h, p, u, pw, _, _, ok := ParseDSNParts(plainDSN, conn.DBIndex); ok {
			opts.Host = h
			opts.Port = p
			opts.Username = u
			opts.Password = pw
		}
	}
	if opts.Host != "" || opts.SSH.Enabled || opts.TLSInsecureSkipVerify {
		conn.Options = MaskConnectionOptions(opts)
	}
}

// MaskDSN replaces any password component in a broker URI with ****** while keeping host/port/db readable.
func MaskDSN(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	hasScheme := strings.Contains(trimmed, "://")
	candidate := trimmed
	if !hasScheme {
		candidate = "redis://" + trimmed
	}
	u, err := url.Parse(candidate)
	if err != nil {
		return maskedSecretPlaceholder
	}
	if u.User != nil {
		if _, hasPass := u.User.Password(); hasPass {
			user := u.User.Username()
			u.User = url.UserPassword(user, maskedSecretPlaceholder)
		}
	}
	masked := u.String()
	// url.UserPassword percent-encodes '*' only if unusual, ensure literal ****** is visible.
	masked = strings.ReplaceAll(masked, "%2A", "*")
	if !hasScheme {
		masked = strings.TrimPrefix(masked, "redis://")
	}
	return masked
}

// MergeMaskedDSN preserves the previous plaintext password when the incoming update DSN is empty or still masked.
func MergeMaskedDSN(incoming, previous string) string {
	incoming = strings.TrimSpace(incoming)
	if incoming == "" || incoming == maskedSecretPlaceholder {
		return previous
	}
	if !strings.Contains(incoming, maskedSecretPlaceholder) {
		return incoming
	}
	// Preserve old password when host/db changed but password kept masked as ******.
	prevPlain := previous
	if !strings.Contains(prevPlain, "://") {
		prevPlain = "redis://" + prevPlain
	}
	prevURL, err1 := url.Parse(prevPlain)
	incCandidate := incoming
	hasScheme := strings.Contains(incoming, "://")
	if !hasScheme {
		incCandidate = "redis://" + incoming
	}
	incURL, err2 := url.Parse(incCandidate)
	if err1 == nil && err2 == nil && prevURL.User != nil && incURL.User != nil {
		if pw, ok := incURL.User.Password(); ok && pw == maskedSecretPlaceholder {
			if oldPW, ok := prevURL.User.Password(); ok {
				incURL.User = url.UserPassword(incURL.User.Username(), oldPW)
				out := incURL.String()
				if !hasScheme {
					out = strings.TrimPrefix(out, "redis://")
				}
				return out
			}
		}
	}
	return incoming
}

func (m *Manager) getDriver(ctx context.Context, connID uint64) (queuedriver.QueueDriver, *model.QueueConnection, error) {
	conn, err := m.store.GetQueueConnection(ctx, connID)
	if err != nil {
		return nil, nil, err
	}
	m.mu.RLock()
	drv, ok := m.drivers[connID]
	m.mu.RUnlock()
	if ok && drv != nil {
		return drv, conn, nil
	}

	plainDSN, err := m.DecryptDSN(conn.EncryptedDSN)
	if err != nil {
		return nil, conn, fmt.Errorf("decrypt queue dsn failed: %w", err)
	}
	if conn.EncryptedOptionsJSON != "" {
		if decOpts, err := m.DecryptOptions(conn.EncryptedOptionsJSON); err == nil {
			conn.Options = &decOpts
		}
	}

	created, err := m.factory(conn, plainDSN)
	conn.Options = nil // Never leave plaintext options attached to returned model.
	if err != nil {
		return nil, conn, err
	}

	m.mu.Lock()
	if existing, exists := m.drivers[connID]; exists && existing != nil {
		m.mu.Unlock()
		_ = created.Close()
		return existing, conn, nil
	}
	m.drivers[connID] = created
	m.mu.Unlock()
	return created, conn, nil
}

// PingConnection tests connectivity for connID and persists updated status/last_error.
func (m *Manager) PingConnection(ctx context.Context, connID uint64) error {
	drv, _, err := m.getDriver(ctx, connID)
	if err != nil {
		_ = m.store.UpdateQueueConnectionStatus(ctx, connID, model.QueueConnStatusError, err.Error())
		return err
	}
	if err := drv.Ping(ctx); err != nil {
		_ = m.store.UpdateQueueConnectionStatus(ctx, connID, model.QueueConnStatusError, err.Error())
		return err
	}
	_ = m.store.UpdateQueueConnectionStatus(ctx, connID, model.QueueConnStatusActive, "")
	return nil
}

// ListQueueStats queries live queue depths/rates from the broker, enriches with pipeline config,
// and feeds observations into AlertEngine QUEUE_BACKLOG rules.
func (m *Manager) ListQueueStats(ctx context.Context, connID uint64, pattern string) ([]EnrichedQueueStats, error) {
	drv, conn, err := m.getDriver(ctx, connID)
	if err != nil {
		_ = m.store.UpdateQueueConnectionStatus(ctx, connID, model.QueueConnStatusError, err.Error())
		return nil, err
	}
	rawStats, err := drv.ListQueueStats(ctx, pattern)
	if err != nil {
		_ = m.store.UpdateQueueConnectionStatus(ctx, connID, model.QueueConnStatusError, err.Error())
		return nil, err
	}
	_ = m.store.UpdateQueueConnectionStatus(ctx, connID, model.QueueConnStatusActive, "")

	out := make([]EnrichedQueueStats, 0, len(rawStats))
	for _, st := range rawStats {
		pipe := matchPipeline(conn.Pipelines, st.QueueName)
		chain := conn.DefaultDecoders
		enriched := EnrichedQueueStats{
			QueueStats:      st,
			ConnectionID:    connID,
			DLQName:         st.DeadLetterKey,
			DelayedZSetName: st.DelayedKey,
		}
		if pipe != nil {
			enriched.PipelineID = pipe.ID
			if pipe.QueueLayout != "" {
				enriched.Layout = pipe.QueueLayout
			}
			if pipe.DLQName != "" {
				enriched.DLQName = pipe.DLQName
			}
			if pipe.DelayedZSetName != "" {
				enriched.DelayedZSetName = pipe.DelayedZSetName
			}
			if len(pipe.DecoderChain) > 0 {
				chain = pipe.DecoderChain
			}
		}
		if enriched.DLQName == "" {
			enriched.DLQName = inferDefaultDLQName(st.QueueName, enriched.Layout)
		}
		if enriched.DelayedZSetName == "" {
			enriched.DelayedZSetName = inferDefaultDelayedName(st.QueueName, enriched.Layout)
		}
		enriched.DecoderChain = append([]string(nil), chain...)
		out = append(out, enriched)

		if m.alerts != nil {
			m.alerts.EvaluateQueueBacklog(ctx, st.QueueName, st.ReadyCount, map[string]string{
				"connection": conn.Name,
				"driver":     conn.Driver,
			})
		}
	}
	return out, nil
}

// PeekMessages losslessly inspects messages from ready/delayed/dlq queues and decodes each payload via Pipeline.
func (m *Manager) PeekMessages(ctx context.Context, req PeekRequest) (*PeekResponse, error) {
	drv, conn, err := m.getDriver(ctx, req.ConnectionID)
	if err != nil {
		return nil, err
	}
	queueName := strings.TrimSpace(req.QueueName)
	if queueName == "" {
		return nil, errors.New("queue name is required")
	}
	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind == "" {
		kind = "ready"
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	offset := req.Offset
	if offset < 0 {
		offset = 0
	}

	pipeCfg := matchPipeline(conn.Pipelines, queueName)
	resolvedKey := queueName
	chain := conn.DefaultDecoders
	if pipeCfg != nil {
		if len(pipeCfg.DecoderChain) > 0 {
			chain = pipeCfg.DecoderChain
		}
		switch kind {
		case "dlq", "dead_letter":
			if pipeCfg.DLQName != "" && !strings.HasSuffix(queueName, ":failed") && !strings.HasSuffix(queueName, ":dlq") && !strings.HasSuffix(queueName, ":dead") {
				resolvedKey = pipeCfg.DLQName
			}
		case "delayed":
			if pipeCfg.DelayedZSetName != "" && !strings.HasSuffix(queueName, ":delayed") {
				resolvedKey = pipeCfg.DelayedZSetName
			}
		}
	}
	if len(req.OverrideDecoders) > 0 {
		chain = req.OverrideDecoders
	}

	decPipe, err := decoder.BuildPipeline(chain)
	if err != nil {
		return nil, err
	}

	var rawMsgs []queuedriver.RawMessage
	switch kind {
	case "ready":
		rawMsgs, err = drv.PeekReady(ctx, resolvedKey, offset, limit)
	case "delayed":
		rawMsgs, err = drv.PeekDelayed(ctx, resolvedKey, offset, limit)
	case "dlq", "dead_letter":
		kind = "dlq"
		rawMsgs, err = drv.PeekDeadLetters(ctx, resolvedKey, offset, limit)
	default:
		return nil, fmt.Errorf("unsupported peek kind %q (expected ready, delayed, or dlq)", kind)
	}
	if err != nil {
		return nil, err
	}

	items := make([]DecodedMessage, 0, len(rawMsgs))
	for _, rm := range rawMsgs {
		item := DecodedMessage{
			ID:         rm.ID,
			Queue:      rm.Queue,
			ScoreOrETA: rm.ScoreOrETA,
			Attempts:   rm.Attempts,
			Headers:    rm.Headers,
			EnqueuedAt: rm.EnqueuedAt,
			RawSize:    len(rm.Payload),
			RawBase64:  base64.StdEncoding.EncodeToString(rm.Payload),
		}
		view, decErr := decPipe.Inspect(ctx, rm.Payload)
		if decErr != nil {
			item.DecodeError = decErr.Error()
			// Still provide safe raw fallback preview so UI can inspect malformed payload.
			fallbackView, _ := decoder.NewPipeline().Inspect(ctx, rm.Payload)
			item.Decoded = fallbackView
		} else {
			item.Decoded = view
		}
		items = append(items, item)
	}

	return &PeekResponse{
		ConnectionID: req.ConnectionID,
		QueueName:    queueName,
		ResolvedKey:  resolvedKey,
		Kind:         kind,
		DecoderChain: decPipe.Steps(),
		Offset:       offset,
		Limit:        limit,
		Items:        items,
	}, nil
}

// TestDecode runs an arbitrary decoder chain on a sample payload for interactive UI previewing.
func (m *Manager) TestDecode(ctx context.Context, raw []byte, chain []string) (*decoder.DecodedView, error) {
	pipe, err := decoder.BuildPipeline(chain)
	if err != nil {
		return nil, err
	}
	return pipe.Inspect(ctx, raw)
}

// ReplayDeadLetters atomically replays selected or batched dead letters back to targetQueue.
func (m *Manager) ReplayDeadLetters(ctx context.Context, connID uint64, dlq, targetQueue string, msgIDs []string, batchLimit int) (queuedriver.ReplayResult, error) {
	drv, _, err := m.getDriver(ctx, connID)
	if err != nil {
		return queuedriver.ReplayResult{}, err
	}
	res, err := drv.ReplayDeadLetters(ctx, dlq, targetQueue, msgIDs, batchLimit)
	if err != nil {
		return queuedriver.ReplayResult{}, err
	}
	m.publishQueueEvent("queue.updated", map[string]any{
		"connection_id": connID,
		"action":        "DLQ_REPLAY",
		"dlq":           dlq,
		"target_queue":  targetQueue,
		"result":        res,
	})
	return res, nil
}

// DeleteDeadLetters atomically deletes confirmed obsolete dead-letter entries.
func (m *Manager) DeleteDeadLetters(ctx context.Context, connID uint64, dlq string, msgIDs []string) (int, error) {
	drv, _, err := m.getDriver(ctx, connID)
	if err != nil {
		return 0, err
	}
	deleted, err := drv.DeleteDeadLetters(ctx, dlq, msgIDs)
	if err != nil {
		return 0, err
	}
	m.publishQueueEvent("queue.updated", map[string]any{
		"connection_id": connID,
		"action":        "DLQ_DELETE",
		"dlq":           dlq,
		"deleted":       deleted,
	})
	return deleted, nil
}

// PurgeQueueAsync creates an AsyncTask and executes PurgeQueue in the background so HTTP callers never block.
func (m *Manager) PurgeQueueAsync(ctx context.Context, connID uint64, queueName, operatorID string) (*model.AsyncTask, error) {
	queueName = strings.TrimSpace(queueName)
	if queueName == "" {
		return nil, errors.New("queue name is required")
	}
	drv, conn, err := m.getDriver(ctx, connID)
	if err != nil {
		return nil, err
	}

	taskID, err := crypto.GenerateRandomToken("task_", 10)
	if err != nil {
		return nil, err
	}
	cmdID, err := crypto.GenerateRandomToken("cmd_", 10)
	if err != nil {
		return nil, err
	}

	task := &model.AsyncTask{
		TaskID:     taskID,
		Action:     "QUEUE_PURGE",
		Title:      fmt.Sprintf("清空队列 %s (%s)", queueName, conn.Name),
		OperatorID: operatorID,
		TotalCount: 1,
		Status:     model.TaskStatusRunning,
		CreatedAt:  time.Now(),
	}
	now := time.Now()
	items := []model.AsyncTaskItem{
		{
			CommandID:  cmdID,
			TaskID:     taskID,
			NodeID:     fmt.Sprintf("queue-conn-%d", connID),
			TargetName: queueName,
			Status:     model.TaskStatusRunning,
			StartedAt:  &now,
		},
	}
	if err := m.store.CreateAsyncTask(ctx, task, items); err != nil {
		return nil, err
	}
	task.Items = items
	m.publishQueueEvent("task.created", task)

	go func() {
		purgeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()

		purged, purgeErr := drv.PurgeQueue(purgeCtx, queueName)
		status := model.TaskStatusSucceeded
		var exitCode int32
		msg := fmt.Sprintf("已清空 %d 条消息", purged)
		output := fmt.Sprintf(`{"connection_id":%d,"queue":%q,"purged_count":%d}`, connID, queueName, purged)
		if purgeErr != nil {
			status = model.TaskStatusFailed
			exitCode = 1
			msg = purgeErr.Error()
			output = ""
		}

		parent, item, changed, casErr := m.store.UpdateTaskItemCAS(purgeCtx, cmdID, status, exitCode, msg, output)
		if casErr != nil {
			m.logger.Printf("[queue] update purge task %s failed: %v", taskID, casErr)
			return
		}
		if changed && parent != nil {
			m.publishQueueEvent("task.completed", map[string]any{
				"task": parent,
				"item": item,
			})
			m.publishQueueEvent("queue.updated", map[string]any{
				"connection_id": connID,
				"action":        "QUEUE_PURGE",
				"queue":         queueName,
				"purged_count":  purged,
				"status":        status,
			})
		}
	}()

	return task, nil
}

// StartBacklogMonitor runs a periodic poller across active queue connections to evaluate QUEUE_BACKLOG alert rules.
func (m *Manager) StartBacklogMonitor(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.pollAllActive(ctx)
			}
		}
	}()
}

func (m *Manager) pollAllActive(ctx context.Context) {
	conns, err := m.store.ListQueueConnections(ctx)
	if err != nil {
		return
	}
	for _, conn := range conns {
		if conn.Status == model.QueueConnStatusDisabled {
			continue
		}
		pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, _ = m.ListQueueStats(pollCtx, conn.ID, "")
		cancel()
	}
}

func (m *Manager) publishQueueEvent(event string, data any) {
	if m.hub != nil {
		m.hub.Publish(event, data)
	}
}

func matchPipeline(pipelines []model.QueuePipeline, queueName string) *model.QueuePipeline {
	var best *model.QueuePipeline
	bestScore := -1
	for i := range pipelines {
		p := &pipelines[i]
		pat := strings.TrimSpace(p.QueuePattern)
		if pat == "" {
			continue
		}
		matched := pat == queueName || pat == "*"
		if !matched {
			if ok, err := path.Match(pat, queueName); err == nil && ok {
				matched = true
			} else if strings.HasSuffix(pat, "*") && strings.HasPrefix(queueName, strings.TrimSuffix(pat, "*")) {
				matched = true
			}
		}
		if !matched {
			continue
		}
		// Prefer exact matches, then longer non-wildcard prefixes.
		score := len(strings.ReplaceAll(pat, "*", ""))
		if pat == queueName {
			score += 10000
		}
		if score > bestScore {
			bestScore = score
			best = p
		}
	}
	return best
}

func inferDefaultDLQName(queueName, layout string) string {
	switch layout {
	case queuedriver.LayoutLaravelRedis, queuedriver.LayoutBullMQ:
		return queueName + ":failed"
	default:
		return queueName + ":dlq"
	}
}

func inferDefaultDelayedName(queueName, layout string) string {
	switch layout {
	case queuedriver.LayoutLaravelRedis, queuedriver.LayoutBullMQ:
		return queueName + ":delayed"
	default:
		return ""
	}
}
