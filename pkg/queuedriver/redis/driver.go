package redis

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"server-center/pkg/queuedriver"
)

const (
	defaultPeekLimit   int64 = 20
	maxPeekLimit       int64 = 200
	defaultBatchReplay int   = 100
	maxScanKeys        int   = 2000
	rateWindowDuration       = 60 * time.Second
)

// Atomic Lua script: replays selected (or up to batchLimit) dead letters from KEYS[1] (list/zset/stream)
// to KEYS[2] (list or stream) in a single atomic transaction, preventing duplicate or lost messages.
const luaReplayDLQ = `
local dlq = KEYS[1]
local target = KEYS[2]
local limit = tonumber(ARGV[1]) or 100
if limit <= 0 then limit = 100 end

local dlqType = redis.call('TYPE', dlq).ok
if dlqType == 'none' then
  return {math.max(#ARGV - 1, 0), 0, math.max(#ARGV - 1, 0)}
end

local targetType = redis.call('TYPE', target).ok
local pushToTarget = function(payload)
  if targetType == 'stream' then
    redis.call('XADD', target, '*', 'payload', payload)
  else
    redis.call('RPUSH', target, payload)
  end
end

local wanted = {}
local wantedCount = #ARGV - 1
for i = 2, #ARGV do
  wanted[ARGV[i]] = (wanted[ARGV[i]] or 0) + 1
end

local replayed = 0
local matchesID = function(id)
  if wanted[id] and wanted[id] > 0 then
    wanted[id] = wanted[id] - 1
    return true
  end
  local bare = string.gsub(id, '^sha1:', '')
  if wanted[bare] and wanted[bare] > 0 then
    wanted[bare] = wanted[bare] - 1
    return true
  end
  return false
end

if dlqType == 'list' then
  if wantedCount == 0 then
    for i = 1, limit do
      local item = redis.call('LPOP', dlq)
      if not item then break end
      pushToTarget(item)
      replayed = replayed + 1
    end
    return {replayed, replayed, 0}
  else
    local items = redis.call('LRANGE', dlq, 0, -1)
    for _, item in ipairs(items) do
      if replayed >= limit then break end
      local id = 'sha1:' .. redis.sha1hex(item)
      if matchesID(id) then
        local removed = redis.call('LREM', dlq, 1, item)
        if removed > 0 then
          pushToTarget(item)
          replayed = replayed + 1
        end
      end
    end
    return {wantedCount, replayed, math.max(wantedCount - replayed, 0)}
  end
elseif dlqType == 'zset' then
  local members = redis.call('ZRANGE', dlq, 0, -1)
  if wantedCount == 0 then
    for _, m in ipairs(members) do
      if replayed >= limit then break end
      local removed = redis.call('ZREM', dlq, m)
      if removed > 0 then
        pushToTarget(m)
        replayed = replayed + 1
      end
    end
    return {replayed, replayed, 0}
  else
    for _, m in ipairs(members) do
      if replayed >= limit then break end
      local id = 'sha1:' .. redis.sha1hex(m)
      if matchesID(id) then
        local removed = redis.call('ZREM', dlq, m)
        if removed > 0 then
          pushToTarget(m)
          replayed = replayed + 1
        end
      end
    end
    return {wantedCount, replayed, math.max(wantedCount - replayed, 0)}
  end
elseif dlqType == 'stream' then
  local entries = redis.call('XRANGE', dlq, '-', '+')
  if wantedCount == 0 then
    for _, entry in ipairs(entries) do
      if replayed >= limit then break end
      local sid = entry[1]
      local fields = entry[2]
      local payload = fields[2] or ''
      for j = 1, #fields, 2 do
        if fields[j] == 'payload' or fields[j] == 'body' or fields[j] == 'data' then
          payload = fields[j + 1]
          break
        end
      end
      pushToTarget(payload)
      redis.call('XDEL', dlq, sid)
      replayed = replayed + 1
    end
    return {replayed, replayed, 0}
  else
    for _, entry in ipairs(entries) do
      if replayed >= limit then break end
      local sid = entry[1]
      if matchesID(sid) then
        local fields = entry[2]
        local payload = fields[2] or ''
        for j = 1, #fields, 2 do
          if fields[j] == 'payload' or fields[j] == 'body' or fields[j] == 'data' then
            payload = fields[j + 1]
            break
          end
        end
        pushToTarget(payload)
        redis.call('XDEL', dlq, sid)
        replayed = replayed + 1
      end
    end
    return {wantedCount, replayed, math.max(wantedCount - replayed, 0)}
  end
end

return {wantedCount, 0, wantedCount}
`

// Atomic Lua script: deletes confirmed obsolete dead-letter entries by ID from list/zset/stream.
const luaDeleteDLQ = `
local dlq = KEYS[1]
local dlqType = redis.call('TYPE', dlq).ok
if dlqType == 'none' or #ARGV == 0 then
  return 0
end

local wanted = {}
for i = 1, #ARGV do
  wanted[ARGV[i]] = (wanted[ARGV[i]] or 0) + 1
end

local matchesID = function(id)
  if wanted[id] and wanted[id] > 0 then
    wanted[id] = wanted[id] - 1
    return true
  end
  local bare = string.gsub(id, '^sha1:', '')
  if wanted[bare] and wanted[bare] > 0 then
    wanted[bare] = wanted[bare] - 1
    return true
  end
  return false
end

local deleted = 0
if dlqType == 'list' then
  local items = redis.call('LRANGE', dlq, 0, -1)
  for _, item in ipairs(items) do
    local id = 'sha1:' .. redis.sha1hex(item)
    if matchesID(id) then
      deleted = deleted + redis.call('LREM', dlq, 1, item)
    end
  end
elseif dlqType == 'zset' then
  local members = redis.call('ZRANGE', dlq, 0, -1)
  for _, m in ipairs(members) do
    local id = 'sha1:' .. redis.sha1hex(m)
    if matchesID(id) then
      deleted = deleted + redis.call('ZREM', dlq, m)
    end
  end
elseif dlqType == 'stream' then
  for i = 1, #ARGV do
    deleted = deleted + redis.call('XDEL', dlq, ARGV[i])
  end
end
return deleted
`

// Atomic Lua script: counts existing elements in a queue and deletes the key.
const luaPurgeQueue = `
local key = KEYS[1]
local t = redis.call('TYPE', key).ok
if t == 'none' then
  return 0
end
local count = 0
if t == 'list' then
  count = redis.call('LLEN', key)
elseif t == 'zset' then
  count = redis.call('ZCARD', key)
elseif t == 'stream' then
  count = redis.call('XLEN', key)
end
redis.call('DEL', key)
return count
`

type rateSample struct {
	at    time.Time
	depth int64
}

// Driver implements queuedriver.QueueDriver for Redis (List / ZSet delayed / Stream / Laravel / BullMQ).
type Driver struct {
	pool      *connPool
	keyPrefix string

	rateMu  sync.Mutex
	samples map[string][]rateSample
	nowFn   func() time.Time
}

// NewDriver constructs a pooled Redis QueueDriver.
func NewDriver(opts Options) (*Driver, error) {
	pool, err := newConnPool(opts)
	if err != nil {
		return nil, err
	}
	return &Driver{
		pool:      pool,
		keyPrefix: strings.TrimSpace(opts.KeyPrefix),
		samples:   make(map[string][]rateSample),
		nowFn:     time.Now,
	}, nil
}

func (d *Driver) Type() string {
	return "redis"
}

func (d *Driver) Ping(ctx context.Context) error {
	val, err := d.pool.Do(ctx, "PING")
	if err != nil {
		return err
	}
	reply, err := val.asString()
	if err != nil {
		return err
	}
	if !strings.EqualFold(reply, "PONG") {
		return fmt.Errorf("redis: unexpected PING reply %q", reply)
	}
	return nil
}

func (d *Driver) Close() error {
	return d.pool.Close()
}

// ListQueueStats scans keys matching pattern (never blocking KEYS *) and aggregates List/ZSet/Stream depths.
func (d *Driver) ListQueueStats(ctx context.Context, pattern string) ([]queuedriver.QueueStats, error) {
	matchPattern := strings.TrimSpace(pattern)
	if matchPattern == "" {
		if d.keyPrefix != "" {
			matchPattern = d.keyPrefix + "*"
		} else {
			matchPattern = "*"
		}
	} else if d.keyPrefix != "" && !strings.HasPrefix(matchPattern, d.keyPrefix) && !strings.HasPrefix(matchPattern, "*") {
		matchPattern = d.keyPrefix + matchPattern
	}

	keys, err := d.scanKeys(ctx, matchPattern, maxScanKeys)
	if err != nil {
		return nil, err
	}

	type keyInfo struct {
		key   string
		rtype string
		count int64
	}
	discovered := make([]keyInfo, 0, len(keys))
	for _, key := range keys {
		rtype, err := d.keyType(ctx, key)
		if err != nil {
			return nil, err
		}
		if rtype != "list" && rtype != "zset" && rtype != "stream" {
			continue
		}
		cnt, err := d.keyLen(ctx, key, rtype)
		if err != nil {
			return nil, err
		}
		discovered = append(discovered, keyInfo{key: key, rtype: rtype, count: cnt})
	}

	// Group companion keys (Laravel :delayed/:reserved/:failed, BullMQ :wait/:delayed/:active/:failed, or :dlq/:dead).
	grouped := make(map[string]*queuedriver.QueueStats)
	ensure := func(base, layout string) *queuedriver.QueueStats {
		st, ok := grouped[base]
		if !ok {
			st = &queuedriver.QueueStats{
				QueueName: base,
				Layout:    layout,
			}
			grouped[base] = st
		} else if st.Layout == "" || st.Layout == queuedriver.LayoutPlainList {
			if layout != "" {
				st.Layout = layout
			}
		}
		return st
	}

	// Track whether BullMQ suffix keys appear for a given prefix.
	bullBases := make(map[string]bool)
	for _, info := range discovered {
		for _, suffix := range []string{":wait", ":active", ":paused"} {
			if strings.HasSuffix(info.key, suffix) {
				bullBases[strings.TrimSuffix(info.key, suffix)] = true
			}
		}
	}

	for _, info := range discovered {
		base, role, layout := classifyRedisQueueKey(info.key, info.rtype, bullBases)
		if role == "ignore" {
			continue
		}
		st := ensure(base, layout)
		switch role {
		case "ready":
			st.ReadyCount += info.count
		case "delayed":
			st.DelayedCount += info.count
			st.DelayedKey = info.key
		case "reserved":
			st.ReservedCount += info.count
			st.ReservedKey = info.key
		case "dlq":
			st.DeadLetterCount += info.count
			st.DeadLetterKey = info.key
		}
	}

	result := make([]queuedriver.QueueStats, 0, len(grouped))
	for _, st := range grouped {
		st.ConsumeRateSec = d.recordAndComputeRate(st.QueueName, st.ReadyCount)
		result = append(result, *st)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].QueueName < result[j].QueueName
	})
	return result, nil
}

// PeekReady losslessly inspects queued messages from a List, Stream, or ZSet without popping.
func (d *Driver) PeekReady(ctx context.Context, queue string, offset, limit int64) ([]queuedriver.RawMessage, error) {
	return d.peekKey(ctx, queue, offset, limit)
}

// PeekDelayed losslessly inspects delayed queue entries (ZSet scores mapped to ScoreOrETA).
func (d *Driver) PeekDelayed(ctx context.Context, delayedQueue string, offset, limit int64) ([]queuedriver.RawMessage, error) {
	return d.peekKey(ctx, delayedQueue, offset, limit)
}

// PeekDeadLetters losslessly inspects dead-letter entries from List, ZSet, or Stream.
func (d *Driver) PeekDeadLetters(ctx context.Context, dlq string, offset, limit int64) ([]queuedriver.RawMessage, error) {
	return d.peekKey(ctx, dlq, offset, limit)
}

// ReplayDeadLetters executes luaReplayDLQ via EVAL to atomically move dead letters back to targetQueue.
func (d *Driver) ReplayDeadLetters(ctx context.Context, dlq, targetQueue string, msgIDs []string, batchLimit int) (queuedriver.ReplayResult, error) {
	dlq = strings.TrimSpace(dlq)
	targetQueue = strings.TrimSpace(targetQueue)
	if dlq == "" || targetQueue == "" {
		return queuedriver.ReplayResult{}, errors.New("redis: dlq and targetQueue are required")
	}
	if batchLimit <= 0 {
		if len(msgIDs) > 0 {
			batchLimit = len(msgIDs)
		} else {
			batchLimit = defaultBatchReplay
		}
	}

	args := make([]any, 0, 5+len(msgIDs))
	args = append(args, "EVAL", luaReplayDLQ, 2, dlq, targetQueue, batchLimit)
	for _, id := range msgIDs {
		id = strings.TrimSpace(id)
		if id != "" {
			args = append(args, id)
		}
	}

	val, err := d.pool.Do(ctx, args...)
	if err != nil {
		return queuedriver.ReplayResult{}, fmt.Errorf("redis: replay dead letters eval failed: %w", err)
	}
	arr, err := val.asArray()
	if err != nil || len(arr) < 3 {
		return queuedriver.ReplayResult{}, fmt.Errorf("redis: unexpected replay lua reply: %v", err)
	}
	reqCnt, _ := arr[0].asInt64()
	repCnt, _ := arr[1].asInt64()
	skipCnt, _ := arr[2].asInt64()
	return queuedriver.ReplayResult{
		Requested: int(reqCnt),
		Replayed:  int(repCnt),
		Skipped:   int(skipCnt),
	}, nil
}

// DeleteDeadLetters executes luaDeleteDLQ via EVAL to atomically delete confirmed obsolete dead letters.
func (d *Driver) DeleteDeadLetters(ctx context.Context, dlq string, msgIDs []string) (int, error) {
	dlq = strings.TrimSpace(dlq)
	if dlq == "" {
		return 0, errors.New("redis: dlq is required")
	}
	cleanIDs := make([]string, 0, len(msgIDs))
	for _, id := range msgIDs {
		if s := strings.TrimSpace(id); s != "" {
			cleanIDs = append(cleanIDs, s)
		}
	}
	if len(cleanIDs) == 0 {
		return 0, nil
	}

	args := make([]any, 0, 4+len(cleanIDs))
	args = append(args, "EVAL", luaDeleteDLQ, 1, dlq)
	for _, id := range cleanIDs {
		args = append(args, id)
	}
	val, err := d.pool.Do(ctx, args...)
	if err != nil {
		return 0, fmt.Errorf("redis: delete dead letters eval failed: %w", err)
	}
	deleted, err := val.asInt64()
	if err != nil {
		return 0, err
	}
	return int(deleted), nil
}

// PurgeQueue atomically counts and removes a queue key via EVAL.
func (d *Driver) PurgeQueue(ctx context.Context, queue string) (int64, error) {
	queue = strings.TrimSpace(queue)
	if queue == "" {
		return 0, errors.New("redis: queue name is required")
	}
	val, err := d.pool.Do(ctx, "EVAL", luaPurgeQueue, 1, queue)
	if err != nil {
		return 0, fmt.Errorf("redis: purge queue eval failed: %w", err)
	}
	return val.asInt64()
}

func (d *Driver) peekKey(ctx context.Context, key string, offset, limit int64) ([]queuedriver.RawMessage, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return []queuedriver.RawMessage{}, nil
	}
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = defaultPeekLimit
	}
	if limit > maxPeekLimit {
		limit = maxPeekLimit
	}

	rtype, err := d.keyType(ctx, key)
	if err != nil {
		return nil, err
	}
	switch rtype {
	case "none":
		return []queuedriver.RawMessage{}, nil

	case "list":
		val, err := d.pool.Do(ctx, "LRANGE", key, offset, offset+limit-1)
		if err != nil {
			return nil, err
		}
		arr, err := val.asArray()
		if err != nil {
			return nil, err
		}
		msgs := make([]queuedriver.RawMessage, 0, len(arr))
		for _, item := range arr {
			raw, err := item.asBytes()
			if err != nil {
				return nil, err
			}
			msgs = append(msgs, buildRawMessage(key, sha1MessageID(raw), raw, 0, nil))
		}
		return msgs, nil

	case "zset":
		val, err := d.pool.Do(ctx, "ZRANGE", key, offset, offset+limit-1, "WITHSCORES")
		if err != nil {
			return nil, err
		}
		arr, err := val.asArray()
		if err != nil {
			return nil, err
		}
		msgs := make([]queuedriver.RawMessage, 0, len(arr)/2)
		for i := 0; i+1 < len(arr); i += 2 {
			raw, err := arr[i].asBytes()
			if err != nil {
				return nil, err
			}
			scoreStr, _ := arr[i+1].asString()
			scoreFloat, _ := strconv.ParseFloat(scoreStr, 64)
			msgs = append(msgs, buildRawMessage(key, sha1MessageID(raw), raw, int64(math.Round(scoreFloat)), nil))
		}
		return msgs, nil

	case "stream":
		fetchCount := offset + limit
		val, err := d.pool.Do(ctx, "XRANGE", key, "-", "+", "COUNT", fetchCount)
		if err != nil {
			return nil, err
		}
		entries, err := val.asArray()
		if err != nil {
			return nil, err
		}
		if offset >= int64(len(entries)) {
			return []queuedriver.RawMessage{}, nil
		}
		slice := entries[offset:]
		if int64(len(slice)) > limit {
			slice = slice[:limit]
		}
		msgs := make([]queuedriver.RawMessage, 0, len(slice))
		for _, entryVal := range slice {
			pair, err := entryVal.asArray()
			if err != nil || len(pair) < 2 {
				continue
			}
			entryID, _ := pair[0].asString()
			fields, _ := pair[1].asArray()

			headers := make(map[string]string)
			var payload []byte
			for j := 0; j+1 < len(fields); j += 2 {
				k, _ := fields[j].asString()
				vBytes, _ := fields[j+1].asBytes()
				if payload == nil && (k == "payload" || k == "body" || k == "data" || k == "message") {
					payload = vBytes
				} else {
					headers[k] = string(vBytes)
				}
			}
			if payload == nil {
				// Serialize full field map as JSON if no dedicated payload field exists.
				payload, _ = json.Marshal(headers)
				headers = nil
			}
			msg := buildRawMessage(key, entryID, payload, 0, headers)
			if ts := parseStreamIDTimestamp(entryID); ts != nil {
				msg.EnqueuedAt = ts
			}
			msgs = append(msgs, msg)
		}
		return msgs, nil

	default:
		return nil, fmt.Errorf("redis: unsupported queue key type %q for %q", rtype, key)
	}
}

func (d *Driver) scanKeys(ctx context.Context, matchPattern string, maxKeys int) ([]string, error) {
	cursor := "0"
	seen := make(map[string]struct{})
	keys := make([]string, 0, 64)

	for {
		val, err := d.pool.Do(ctx, "SCAN", cursor, "MATCH", matchPattern, "COUNT", 200)
		if err != nil {
			return nil, err
		}
		pair, err := val.asArray()
		if err != nil || len(pair) < 2 {
			return nil, errors.New("redis: malformed SCAN reply")
		}
		nextCursor, err := pair[0].asString()
		if err != nil {
			return nil, err
		}
		batch, err := pair[1].asStringSlice()
		if err != nil {
			return nil, err
		}
		for _, k := range batch {
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			keys = append(keys, k)
			if len(keys) >= maxKeys {
				return keys, nil
			}
		}
		if nextCursor == "0" || nextCursor == "" {
			break
		}
		cursor = nextCursor
	}
	return keys, nil
}

func (d *Driver) keyType(ctx context.Context, key string) (string, error) {
	val, err := d.pool.Do(ctx, "TYPE", key)
	if err != nil {
		return "", err
	}
	return val.asString()
}

func (d *Driver) keyLen(ctx context.Context, key, rtype string) (int64, error) {
	var cmd string
	switch rtype {
	case "list":
		cmd = "LLEN"
	case "zset":
		cmd = "ZCARD"
	case "stream":
		cmd = "XLEN"
	default:
		return 0, nil
	}
	val, err := d.pool.Do(ctx, cmd, key)
	if err != nil {
		return 0, err
	}
	return val.asInt64()
}

func (d *Driver) recordAndComputeRate(queueName string, depth int64) float64 {
	now := d.nowFn()
	d.rateMu.Lock()
	defer d.rateMu.Unlock()

	history := d.samples[queueName]
	cutoff := now.Add(-rateWindowDuration)
	pruned := history[:0]
	for _, s := range history {
		if !s.at.Before(cutoff) {
			pruned = append(pruned, s)
		}
	}
	pruned = append(pruned, rateSample{at: now, depth: depth})
	if len(pruned) > 20 {
		pruned = pruned[len(pruned)-20:]
	}
	d.samples[queueName] = pruned

	if len(pruned) < 2 {
		return 0
	}
	oldest := pruned[0]
	latest := pruned[len(pruned)-1]
	elapsed := latest.at.Sub(oldest.at).Seconds()
	if elapsed <= 0.001 {
		return 0
	}
	consumed := float64(oldest.depth - latest.depth)
	if consumed <= 0 {
		return 0
	}
	return math.Round((consumed/elapsed)*100) / 100
}

func classifyRedisQueueKey(key, rtype string, bullBases map[string]bool) (base, role, layout string) {
	if strings.HasSuffix(key, ":notify") {
		return strings.TrimSuffix(key, ":notify"), "ignore", queuedriver.LayoutLaravelRedis
	}
	if strings.HasSuffix(key, ":wait") {
		return strings.TrimSuffix(key, ":wait"), "ready", queuedriver.LayoutBullMQ
	}
	if strings.HasSuffix(key, ":active") {
		return strings.TrimSuffix(key, ":active"), "reserved", queuedriver.LayoutBullMQ
	}
	if strings.HasSuffix(key, ":paused") {
		return strings.TrimSuffix(key, ":paused"), "ready", queuedriver.LayoutBullMQ
	}
	if strings.HasSuffix(key, ":delayed") {
		b := strings.TrimSuffix(key, ":delayed")
		if bullBases[b] {
			return b, "delayed", queuedriver.LayoutBullMQ
		}
		return b, "delayed", queuedriver.LayoutLaravelRedis
	}
	if strings.HasSuffix(key, ":reserved") {
		return strings.TrimSuffix(key, ":reserved"), "reserved", queuedriver.LayoutLaravelRedis
	}
	if strings.HasSuffix(key, ":failed") {
		b := strings.TrimSuffix(key, ":failed")
		if bullBases[b] {
			return b, "dlq", queuedriver.LayoutBullMQ
		}
		return b, "dlq", queuedriver.LayoutLaravelRedis
	}
	if strings.HasSuffix(key, ":dlq") {
		return strings.TrimSuffix(key, ":dlq"), "dlq", queuedriver.LayoutPlainList
	}
	if strings.HasSuffix(key, ":dead") {
		return strings.TrimSuffix(key, ":dead"), "dlq", queuedriver.LayoutPlainList
	}

	if rtype == "stream" {
		return key, "ready", queuedriver.LayoutRedisStream
	}
	if rtype == "zset" {
		return key, "delayed", queuedriver.LayoutPlainList
	}
	return key, "ready", queuedriver.LayoutPlainList
}

func sha1MessageID(payload []byte) string {
	sum := sha1.Sum(payload)
	return "sha1:" + hex.EncodeToString(sum[:])
}

func buildRawMessage(queue, id string, payload []byte, scoreOrETA int64, headers map[string]string) queuedriver.RawMessage {
	msg := queuedriver.RawMessage{
		ID:         id,
		Queue:      queue,
		Payload:    payload,
		ScoreOrETA: scoreOrETA,
		Headers:    headers,
	}
	// Best-effort inspect JSON envelope for attempts & enqueued timestamp without failing on non-JSON payloads.
	trimmed := strings.TrimSpace(string(payload))
	if strings.HasPrefix(trimmed, "{") && json.Valid(payload) {
		var env map[string]any
		if err := json.Unmarshal(payload, &env); err == nil {
			if a, ok := env["attempts"].(float64); ok {
				msg.Attempts = int(a)
			}
			for _, tsKey := range []string{"pushedAt", "enqueued_at", "timestamp"} {
				if rawTS, ok := env[tsKey]; ok {
					if t := parseUnixAny(rawTS); t != nil {
						msg.EnqueuedAt = t
						break
					}
				}
			}
		}
	}
	return msg
}

func parseUnixAny(v any) *time.Time {
	switch x := v.(type) {
	case float64:
		if x > 1e12 {
			t := time.UnixMilli(int64(x)).UTC()
			return &t
		}
		if x > 1e9 {
			t := time.Unix(int64(x), 0).UTC()
			return &t
		}
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
			return parseUnixAny(f)
		}
	}
	return nil
}

func parseStreamIDTimestamp(id string) *time.Time {
	parts := strings.SplitN(id, "-", 2)
	if len(parts) == 0 {
		return nil
	}
	ms, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || ms <= 0 {
		return nil
	}
	t := time.UnixMilli(ms).UTC()
	return &t
}

var _ queuedriver.QueueDriver = (*Driver)(nil)
