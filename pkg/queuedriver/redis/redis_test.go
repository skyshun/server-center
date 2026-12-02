package redis

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"fmt"
	"math/big"
	"net"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"server-center/pkg/queuedriver"
)

// miniRedis is a lightweight in-process RESP2 server using net.Pipe for deterministic, sandbox-safe offline tests.
type miniRedis struct {
	mu       sync.Mutex
	tlsCfg   *tls.Config
	password string
	username string
	dbs      map[int]*miniDB
	conns    []net.Conn

	evalCalls int
	lastLua   string
}

type miniDB struct {
	lists   map[string][][]byte
	zsets   map[string][]zsetItem
	streams map[string][]streamItem
}

type zsetItem struct {
	member []byte
	score  float64
}

type streamItem struct {
	id     string
	fields [][2]string
}

func newMiniRedis(t *testing.T, username, password string, useTLS bool) *miniRedis {
	t.Helper()
	var tlsCfg *tls.Config
	if useTLS {
		cert := generateSelfSignedCert(t)
		tlsCfg = &tls.Config{Certificates: []tls.Certificate{cert}}
	}
	s := &miniRedis{
		tlsCfg:   tlsCfg,
		username: username,
		password: password,
		dbs:      make(map[int]*miniDB),
	}
	t.Cleanup(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, c := range s.conns {
			_ = c.Close()
		}
	})
	return s
}

func (s *miniRedis) addr() string {
	return "127.0.0.1:6379"
}

func (s *miniRedis) dialContext(_ context.Context, _, _ string) (net.Conn, error) {
	clientConn, serverConn := net.Pipe()
	s.mu.Lock()
	s.conns = append(s.conns, clientConn, serverConn)
	s.mu.Unlock()
	if s.tlsCfg != nil {
		go s.handleConn(tls.Server(serverConn, s.tlsCfg))
	} else {
		go s.handleConn(serverConn)
	}
	return clientConn, nil
}

func (s *miniRedis) db(idx int) *miniDB {
	d, ok := s.dbs[idx]
	if !ok {
		d = &miniDB{
			lists:   make(map[string][][]byte),
			zsets:   make(map[string][]zsetItem),
			streams: make(map[string][]streamItem),
		}
		s.dbs[idx] = d
	}
	return d
}

func (s *miniRedis) seedList(dbIdx int, key string, items ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.db(dbIdx)
	for _, it := range items {
		d.lists[key] = append(d.lists[key], []byte(it))
	}
}

func (s *miniRedis) seedZSet(dbIdx int, key string, score float64, member string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.db(dbIdx)
	d.zsets[key] = append(d.zsets[key], zsetItem{member: []byte(member), score: score})
	sort.Slice(d.zsets[key], func(i, j int) bool { return d.zsets[key][i].score < d.zsets[key][j].score })
}

func (s *miniRedis) seedStream(dbIdx int, key, id, payload string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.db(dbIdx)
	d.streams[key] = append(d.streams[key], streamItem{
		id:     id,
		fields: [][2]string{{"payload", payload}, {"source", "worker-1"}},
	})
}

func (s *miniRedis) handleConn(conn net.Conn) {
	defer conn.Close()
	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)

	authed := s.password == ""
	curDB := 0

	for {
		val, err := readRESPValue(br)
		if err != nil {
			return
		}
		arr, err := val.asArray()
		if err != nil || len(arr) == 0 {
			writeRESPError(bw, "ERR protocol error")
			continue
		}
		args := make([]string, len(arr))
		for i, a := range arr {
			args[i], _ = a.asString()
		}
		cmd := strings.ToUpper(args[0])

		if cmd == "AUTH" {
			ok := false
			if len(args) == 2 && args[1] == s.password && (s.username == "" || s.username == "default") {
				ok = true
			} else if len(args) == 3 && args[1] == s.username && args[2] == s.password {
				ok = true
			}
			if ok {
				authed = true
				writeRESPSimple(bw, "OK")
			} else {
				writeRESPError(bw, "WRONGPASS invalid username-password pair")
			}
			continue
		}
		if !authed {
			writeRESPError(bw, "NOAUTH Authentication required.")
			continue
		}

		switch cmd {
		case "PING":
			writeRESPSimple(bw, "PONG")
		case "SELECT":
			idx, _ := strconv.Atoi(args[1])
			curDB = idx
			writeRESPSimple(bw, "OK")
		case "SCAN":
			pattern := "*"
			for i := 2; i+1 < len(args); i++ {
				if strings.EqualFold(args[i], "MATCH") {
					pattern = args[i+1]
				}
			}
			s.mu.Lock()
			d := s.db(curDB)
			var matched []string
			collect := func(k string) {
				if ok, _ := path.Match(pattern, k); ok || pattern == "*" {
					matched = append(matched, k)
				}
			}
			for k := range d.lists {
				collect(k)
			}
			for k := range d.zsets {
				collect(k)
			}
			for k := range d.streams {
				collect(k)
			}
			s.mu.Unlock()
			sort.Strings(matched)
			// Return [ "0", matched ]
			fmt.Fprintf(bw, "*2\r\n$1\r\n0\r\n*%d\r\n", len(matched))
			for _, k := range matched {
				fmt.Fprintf(bw, "$%d\r\n%s\r\n", len(k), k)
			}
			_ = bw.Flush()

		case "TYPE":
			s.mu.Lock()
			t := s.db(curDB).typeOf(args[1])
			s.mu.Unlock()
			writeRESPSimple(bw, t)

		case "LLEN":
			s.mu.Lock()
			n := len(s.db(curDB).lists[args[1]])
			s.mu.Unlock()
			writeRESPInt(bw, int64(n))

		case "ZCARD":
			s.mu.Lock()
			n := len(s.db(curDB).zsets[args[1]])
			s.mu.Unlock()
			writeRESPInt(bw, int64(n))

		case "XLEN":
			s.mu.Lock()
			n := len(s.db(curDB).streams[args[1]])
			s.mu.Unlock()
			writeRESPInt(bw, int64(n))

		case "LRANGE":
			start, _ := strconv.Atoi(args[2])
			stop, _ := strconv.Atoi(args[3])
			s.mu.Lock()
			items := s.db(curDB).lists[args[1]]
			slice := sliceRange(items, start, stop)
			s.mu.Unlock()
			fmt.Fprintf(bw, "*%d\r\n", len(slice))
			for _, b := range slice {
				fmt.Fprintf(bw, "$%d\r\n", len(b))
				_, _ = bw.Write(b)
				_, _ = bw.WriteString("\r\n")
			}
			_ = bw.Flush()

		case "ZRANGE":
			start, _ := strconv.Atoi(args[2])
			stop, _ := strconv.Atoi(args[3])
			withScores := len(args) > 4 && strings.EqualFold(args[4], "WITHSCORES")
			s.mu.Lock()
			items := s.db(curDB).zsets[args[1]]
			slice := sliceRange(items, start, stop)
			s.mu.Unlock()
			if withScores {
				fmt.Fprintf(bw, "*%d\r\n", len(slice)*2)
				for _, it := range slice {
					sc := strconv.FormatFloat(it.score, 'f', -1, 64)
					fmt.Fprintf(bw, "$%d\r\n%s\r\n$%d\r\n%s\r\n", len(it.member), string(it.member), len(sc), sc)
				}
			} else {
				fmt.Fprintf(bw, "*%d\r\n", len(slice))
				for _, it := range slice {
					fmt.Fprintf(bw, "$%d\r\n%s\r\n", len(it.member), string(it.member))
				}
			}
			_ = bw.Flush()

		case "XRANGE":
			count := -1
			for i := 4; i+1 < len(args); i++ {
				if strings.EqualFold(args[i], "COUNT") {
					count, _ = strconv.Atoi(args[i+1])
				}
			}
			s.mu.Lock()
			entries := append([]streamItem(nil), s.db(curDB).streams[args[1]]...)
			s.mu.Unlock()
			if count >= 0 && count < len(entries) {
				entries = entries[:count]
			}
			fmt.Fprintf(bw, "*%d\r\n", len(entries))
			for _, e := range entries {
				fmt.Fprintf(bw, "*2\r\n$%d\r\n%s\r\n*%d\r\n", len(e.id), e.id, len(e.fields)*2)
				for _, kv := range e.fields {
					fmt.Fprintf(bw, "$%d\r\n%s\r\n$%d\r\n%s\r\n", len(kv[0]), kv[0], len(kv[1]), kv[1])
				}
			}
			_ = bw.Flush()

		case "EVAL":
			script := args[1]
			numKeys, _ := strconv.Atoi(args[2])
			keys := args[3 : 3+numKeys]
			argv := args[3+numKeys:]
			s.mu.Lock()
			s.evalCalls++
			s.lastLua = script
			d := s.db(curDB)
			switch script {
			case luaReplayDLQ:
				req, rep, skip := s.execReplay(d, keys[0], keys[1], argv)
				s.mu.Unlock()
				fmt.Fprintf(bw, "*3\r\n:%d\r\n:%d\r\n:%d\r\n", req, rep, skip)
				_ = bw.Flush()
			case luaDeleteDLQ:
				del := s.execDelete(d, keys[0], argv)
				s.mu.Unlock()
				writeRESPInt(bw, int64(del))
			case luaPurgeQueue:
				cnt := s.execPurge(d, keys[0])
				s.mu.Unlock()
				writeRESPInt(bw, cnt)
			default:
				s.mu.Unlock()
				writeRESPError(bw, "ERR unknown lua script in test server")
			}

		default:
			writeRESPError(bw, "ERR unsupported test cmd "+cmd)
		}
	}
}

func (d *miniDB) typeOf(key string) string {
	if len(d.lists[key]) > 0 {
		return "list"
	}
	if len(d.zsets[key]) > 0 {
		return "zset"
	}
	if len(d.streams[key]) > 0 {
		return "stream"
	}
	return "none"
}

func (s *miniRedis) execReplay(d *miniDB, dlq, target string, argv []string) (int, int, int) {
	limit := 100
	if len(argv) > 0 {
		if n, err := strconv.Atoi(argv[0]); err == nil && n > 0 {
			limit = n
		}
	}
	wanted := map[string]int{}
	wantedCount := 0
	for _, id := range argv[1:] {
		wanted[id]++
		wantedCount++
	}
	match := func(id string) bool {
		if wanted[id] > 0 {
			wanted[id]--
			return true
		}
		bare := strings.TrimPrefix(id, "sha1:")
		if wanted[bare] > 0 {
			wanted[bare]--
			return true
		}
		return false
	}
	pushTarget := func(payload []byte) {
		if d.typeOf(target) == "stream" {
			nextID := fmt.Sprintf("%d-0", time.Now().UnixMilli())
			d.streams[target] = append(d.streams[target], streamItem{
				id:     nextID,
				fields: [][2]string{{"payload", string(payload)}},
			})
		} else {
			d.lists[target] = append(d.lists[target], payload)
		}
	}

	replayed := 0
	switch d.typeOf(dlq) {
	case "list":
		items := d.lists[dlq]
		var remaining [][]byte
		for _, item := range items {
			sum := sha1.Sum(item)
			id := "sha1:" + hex.EncodeToString(sum[:])
			if replayed < limit && (wantedCount == 0 || match(id)) {
				pushTarget(item)
				replayed++
			} else {
				remaining = append(remaining, item)
			}
		}
		d.lists[dlq] = remaining
	case "zset":
		items := d.zsets[dlq]
		var remaining []zsetItem
		for _, item := range items {
			sum := sha1.Sum(item.member)
			id := "sha1:" + hex.EncodeToString(sum[:])
			if replayed < limit && (wantedCount == 0 || match(id)) {
				pushTarget(item.member)
				replayed++
			} else {
				remaining = append(remaining, item)
			}
		}
		d.zsets[dlq] = remaining
	case "stream":
		items := d.streams[dlq]
		var remaining []streamItem
		for _, item := range items {
			if replayed < limit && (wantedCount == 0 || match(item.id)) {
				var payload []byte
				for _, kv := range item.fields {
					if kv[0] == "payload" {
						payload = []byte(kv[1])
						break
					}
				}
				pushTarget(payload)
				replayed++
			} else {
				remaining = append(remaining, item)
			}
		}
		d.streams[dlq] = remaining
	}

	if wantedCount == 0 {
		return replayed, replayed, 0
	}
	return wantedCount, replayed, wantedCount - replayed
}

func (s *miniRedis) execDelete(d *miniDB, dlq string, ids []string) int {
	wanted := map[string]int{}
	for _, id := range ids {
		wanted[id]++
	}
	match := func(id string) bool {
		if wanted[id] > 0 {
			wanted[id]--
			return true
		}
		bare := strings.TrimPrefix(id, "sha1:")
		if wanted[bare] > 0 {
			wanted[bare]--
			return true
		}
		return false
	}
	deleted := 0
	switch d.typeOf(dlq) {
	case "list":
		var rem [][]byte
		for _, item := range d.lists[dlq] {
			sum := sha1.Sum(item)
			if match("sha1:" + hex.EncodeToString(sum[:])) {
				deleted++
			} else {
				rem = append(rem, item)
			}
		}
		d.lists[dlq] = rem
	case "zset":
		var rem []zsetItem
		for _, item := range d.zsets[dlq] {
			sum := sha1.Sum(item.member)
			if match("sha1:" + hex.EncodeToString(sum[:])) {
				deleted++
			} else {
				rem = append(rem, item)
			}
		}
		d.zsets[dlq] = rem
	case "stream":
		var rem []streamItem
		for _, item := range d.streams[dlq] {
			if match(item.id) {
				deleted++
			} else {
				rem = append(rem, item)
			}
		}
		d.streams[dlq] = rem
	}
	return deleted
}

func (s *miniRedis) execPurge(d *miniDB, key string) int64 {
	var cnt int64
	switch d.typeOf(key) {
	case "list":
		cnt = int64(len(d.lists[key]))
		delete(d.lists, key)
	case "zset":
		cnt = int64(len(d.zsets[key]))
		delete(d.zsets, key)
	case "stream":
		cnt = int64(len(d.streams[key]))
		delete(d.streams, key)
	}
	return cnt
}

func sliceRange[T any](items []T, start, stop int) []T {
	n := len(items)
	if n == 0 {
		return nil
	}
	if start < 0 {
		start = n + start
	}
	if stop < 0 {
		stop = n + stop
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		return nil
	}
	return items[start : stop+1]
}

func writeRESPSimple(bw *bufio.Writer, s string) {
	_, _ = fmt.Fprintf(bw, "+%s\r\n", s)
	_ = bw.Flush()
}

func writeRESPError(bw *bufio.Writer, s string) {
	_, _ = fmt.Fprintf(bw, "-%s\r\n", s)
	_ = bw.Flush()
}

func writeRESPInt(bw *bufio.Writer, n int64) {
	_, _ = fmt.Fprintf(bw, ":%d\r\n", n)
	_ = bw.Flush()
}

func generateSelfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
}

func TestRedisDriverEndToEndStatsPeekReplayDeletePurge(t *testing.T) {
	srv := newMiniRedis(t, "ops", "s3cr3t", false)
	// Seed DB 2 with Laravel list/zset/dlq, BullMQ keys, and Redis Stream.
	srv.seedList(2, "laravel:queues:orders",
		`{"uuid":"ord-1","attempts":1,"pushedAt":1700000100}`,
		`{"uuid":"ord-2","attempts":2}`,
	)
	srv.seedZSet(2, "laravel:queues:orders:delayed", 1730000500, `{"uuid":"ord-delayed-1"}`)
	srv.seedZSet(2, "laravel:queues:orders:reserved", 1730000100, `{"uuid":"ord-res-1"}`)
	srv.seedList(2, "laravel:queues:orders:failed",
		`{"uuid":"dlq-1","error":"timeout"}`,
		`{"uuid":"dlq-2","error":"db down"}`,
		`{"uuid":"dlq-3","error":"panic"}`,
	)
	srv.seedStream(2, "events:billing", "1700000200000-0", `{"event":"paid","amount":99}`)
	srv.seedStream(2, "events:billing:dlq", "1700000201000-0", `{"event":"failed_charge"}`)

	drv, err := NewDriver(Options{
		DSN:         fmt.Sprintf("redis://ops:s3cr3t@%s/2", srv.addr()),
		DialContext: srv.dialContext,
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}
	defer drv.Close()

	ctx := context.Background()
	if err := drv.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	// 1. Discover & aggregate queue stats.
	now := time.Unix(1700000000, 0)
	drv.nowFn = func() time.Time { return now }

	stats, err := drv.ListQueueStats(ctx, "*")
	if err != nil {
		t.Fatalf("ListQueueStats failed: %v", err)
	}
	byName := map[string]queuedriver.QueueStats{}
	for _, st := range stats {
		byName[st.QueueName] = st
	}
	orders, ok := byName["laravel:queues:orders"]
	if !ok {
		t.Fatalf("expected laravel:queues:orders in stats, got %+v", stats)
	}
	if orders.ReadyCount != 2 || orders.DelayedCount != 1 || orders.ReservedCount != 1 || orders.DeadLetterCount != 3 {
		t.Fatalf("unexpected orders stats: %+v", orders)
	}
	billing, ok := byName["events:billing"]
	if !ok || billing.Layout != queuedriver.LayoutRedisStream || billing.ReadyCount != 1 || billing.DeadLetterCount != 1 {
		t.Fatalf("unexpected billing stream stats: %+v", billing)
	}

	// Simulate consumption of 1 item over 2 seconds -> ConsumeRateSec = 0.5/s.
	srv.mu.Lock()
	srv.db(2).lists["laravel:queues:orders"] = srv.db(2).lists["laravel:queues:orders"][1:]
	srv.mu.Unlock()
	now = now.Add(2 * time.Second)
	stats2, err := drv.ListQueueStats(ctx, "laravel:*")
	if err != nil || len(stats2) != 1 {
		t.Fatalf("ListQueueStats filtered failed: err=%v stats=%+v", err, stats2)
	}
	if stats2[0].ConsumeRateSec != 0.5 {
		t.Fatalf("expected ConsumeRateSec=0.5, got %v", stats2[0].ConsumeRateSec)
	}

	// 2. Lossless PeekReady, PeekDelayed, PeekDeadLetters.
	readyMsgs, err := drv.PeekReady(ctx, "laravel:queues:orders", 0, 10)
	if err != nil || len(readyMsgs) != 1 || readyMsgs[0].Attempts != 2 {
		t.Fatalf("PeekReady mismatch: err=%v msgs=%+v", err, readyMsgs)
	}
	delayedMsgs, err := drv.PeekDelayed(ctx, "laravel:queues:orders:delayed", 0, 10)
	if err != nil || len(delayedMsgs) != 1 || delayedMsgs[0].ScoreOrETA != 1730000500 {
		t.Fatalf("PeekDelayed mismatch: err=%v msgs=%+v", err, delayedMsgs)
	}
	dlqMsgs, err := drv.PeekDeadLetters(ctx, "laravel:queues:orders:failed", 0, 10)
	if err != nil || len(dlqMsgs) != 3 {
		t.Fatalf("PeekDeadLetters mismatch: err=%v len=%d", err, len(dlqMsgs))
	}

	// Verify peek is lossless (count still 3).
	dlqAgain, _ := drv.PeekDeadLetters(ctx, "laravel:queues:orders:failed", 0, 10)
	if len(dlqAgain) != 3 {
		t.Fatalf("PeekDeadLetters was not lossless: len=%d", len(dlqAgain))
	}

	// 3. Atomic Lua ReplayDeadLetters: 1 valid ID + 1 nonexistent ID -> Replayed=1, Skipped=1.
	repRes, err := drv.ReplayDeadLetters(ctx, "laravel:queues:orders:failed", "laravel:queues:orders", []string{dlqMsgs[0].ID, "sha1:missing"}, 10)
	if err != nil {
		t.Fatalf("ReplayDeadLetters failed: %v", err)
	}
	if repRes.Requested != 2 || repRes.Replayed != 1 || repRes.Skipped != 1 {
		t.Fatalf("unexpected ReplayResult: %+v", repRes)
	}
	// Ready queue should now have 2 messages, DLQ should have 2 messages.
	readyAfter, _ := drv.PeekReady(ctx, "laravel:queues:orders", 0, 10)
	dlqAfter, _ := drv.PeekDeadLetters(ctx, "laravel:queues:orders:failed", 0, 10)
	if len(readyAfter) != 2 || len(dlqAfter) != 2 {
		t.Fatalf("post-replay counts mismatch: ready=%d dlq=%d", len(readyAfter), len(dlqAfter))
	}

	// 4. Stream DLQ atomic replay back to target Stream.
	streamDLQ, err := drv.PeekDeadLetters(ctx, "events:billing:dlq", 0, 10)
	if err != nil || len(streamDLQ) != 1 || streamDLQ[0].ID != "1700000201000-0" {
		t.Fatalf("PeekDeadLetters stream mismatch: err=%v msgs=%+v", err, streamDLQ)
	}
	sRep, err := drv.ReplayDeadLetters(ctx, "events:billing:dlq", "events:billing", []string{"1700000201000-0"}, 10)
	if err != nil || sRep.Replayed != 1 {
		t.Fatalf("stream ReplayDeadLetters failed: err=%v res=%+v", err, sRep)
	}
	streamReady, _ := drv.PeekReady(ctx, "events:billing", 0, 10)
	if len(streamReady) != 2 {
		t.Fatalf("expected 2 stream entries after replay, got %d", len(streamReady))
	}

	// 5. Atomic DeleteDeadLetters.
	deleted, err := drv.DeleteDeadLetters(ctx, "laravel:queues:orders:failed", []string{dlqAfter[0].ID})
	if err != nil || deleted != 1 {
		t.Fatalf("DeleteDeadLetters failed: err=%v deleted=%d", err, deleted)
	}

	// 6. Atomic PurgeQueue.
	purged, err := drv.PurgeQueue(ctx, "laravel:queues:orders")
	if err != nil || purged != 2 {
		t.Fatalf("PurgeQueue failed: err=%v purged=%d", err, purged)
	}
	afterPurge, _ := drv.PeekReady(ctx, "laravel:queues:orders", 0, 10)
	if len(afterPurge) != 0 {
		t.Fatalf("expected empty queue after purge, got %d", len(afterPurge))
	}
}

func TestRedisDriverTLSAndAuthFailure(t *testing.T) {
	srv := newMiniRedis(t, "", "topsecret", true)
	ctx := context.Background()

	// Valid TLS + password.
	drv, err := NewDriver(Options{
		DSN:                   fmt.Sprintf("rediss://:topsecret@%s/0", srv.addr()),
		TLSInsecureSkipVerify: true,
		DialContext:           srv.dialContext,
	})
	if err != nil {
		t.Fatalf("NewDriver TLS failed: %v", err)
	}
	defer drv.Close()
	if err := drv.Ping(ctx); err != nil {
		t.Fatalf("TLS Ping failed: %v", err)
	}

	// Wrong password must fail AUTH cleanly.
	badDrv, err := NewDriver(Options{
		DSN:                   fmt.Sprintf("rediss://:wrong@%s/0", srv.addr()),
		TLSInsecureSkipVerify: true,
		DialContext:           srv.dialContext,
	})
	if err != nil {
		t.Fatalf("NewDriver bad password init failed: %v", err)
	}
	defer badDrv.Close()
	if err := badDrv.Ping(ctx); err == nil {
		t.Fatalf("expected AUTH failure with wrong password")
	}
}
