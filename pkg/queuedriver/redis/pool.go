package redis

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"server-center/pkg/queuedriver"
)

// Options configures the centralized Redis connection pool, TLS, and optional SSH bastion tunnel.
type Options struct {
	DSN                   string
	DBIndex               int
	TLSEnabled            bool
	TLSInsecureSkipVerify bool
	KeyPrefix             string
	SSH                   *queuedriver.SSHConfig
	DialTimeout           time.Duration
	ReadTimeout           time.Duration
	WriteTimeout          time.Duration
	MaxIdle               int
	MaxOpen               int
	IdleTimeout           time.Duration
	// Optional custom dialer (useful for proxies, tunnels, or in-memory net.Pipe tests).
	// When SSH.Enabled is true, DialContext is used to dial the SSH bastion host instead of Redis directly.
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
}

type parsedDSN struct {
	addr       string
	username   string
	password   string
	db         int
	tlsEnabled bool
}

// ParseDSN parses redis://, rediss://, or bare host:port addresses cleanly.
func ParseDSN(raw string, fallbackDB int, forceTLS bool) (parsedDSN, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return parsedDSN{}, errors.New("redis: dsn is required")
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "redis://" + trimmed
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return parsedDSN{}, fmt.Errorf("redis: invalid dsn: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "redis" && scheme != "rediss" {
		return parsedDSN{}, fmt.Errorf("redis: unsupported scheme %q (expected redis or rediss)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return parsedDSN{}, errors.New("redis: host is required in dsn")
	}
	port := u.Port()
	if port == "" {
		port = "6379"
	}

	out := parsedDSN{
		addr:       net.JoinHostPort(host, port),
		db:         fallbackDB,
		tlsEnabled: forceTLS || scheme == "rediss",
	}
	if u.User != nil {
		out.username = u.User.Username()
		if pw, ok := u.User.Password(); ok {
			out.password = pw
		}
	}
	if p := strings.Trim(u.Path, "/"); p != "" {
		dbNum, err := strconv.Atoi(p)
		if err != nil || dbNum < 0 {
			return parsedDSN{}, fmt.Errorf("redis: invalid db index %q in dsn", p)
		}
		out.db = dbNum
	}
	if out.db < 0 {
		out.db = 0
	}
	return out, nil
}

type pooledConn struct {
	netConn  net.Conn
	br       *bufio.Reader
	bw       *bufio.Writer
	lastUsed time.Time
}

func (c *pooledConn) close() {
	if c != nil && c.netConn != nil {
		_ = c.netConn.Close()
	}
}

type connPool struct {
	cfg                   parsedDSN
	dialTimeout           time.Duration
	readTimeout           time.Duration
	writeTimeout          time.Duration
	idleTimeout           time.Duration
	maxIdle               int
	maxOpen               int
	tlsInsecureSkipVerify bool
	dialContext           func(ctx context.Context, network, addr string) (net.Conn, error)
	tunnel                *sshTunnel

	sem    chan struct{}
	mu     sync.Mutex
	idle   []*pooledConn
	closed bool
}

func newConnPool(opts Options) (*connPool, error) {
	cfg, err := ParseDSN(opts.DSN, opts.DBIndex, opts.TLSEnabled)
	if err != nil {
		return nil, err
	}
	dialTimeout := opts.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	readTimeout := opts.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = 5 * time.Second
	}
	writeTimeout := opts.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = 5 * time.Second
	}
	idleTimeout := opts.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 3 * time.Minute
	}
	maxIdle := opts.MaxIdle
	if maxIdle <= 0 {
		maxIdle = 8
	}
	maxOpen := opts.MaxOpen
	if maxOpen <= 0 {
		maxOpen = 16
	}
	if maxIdle > maxOpen {
		maxIdle = maxOpen
	}

	dialFn := opts.DialContext
	var tunnel *sshTunnel
	if opts.SSH != nil && opts.SSH.Enabled {
		var err error
		tunnel, err = newSSHTunnel(*opts.SSH, dialTimeout, opts.DialContext)
		if err != nil {
			return nil, err
		}
		dialFn = tunnel.DialContext
	}

	return &connPool{
		cfg:                   cfg,
		dialTimeout:           dialTimeout,
		readTimeout:           readTimeout,
		writeTimeout:          writeTimeout,
		idleTimeout:           idleTimeout,
		maxIdle:               maxIdle,
		maxOpen:               maxOpen,
		tlsInsecureSkipVerify: opts.TLSInsecureSkipVerify,
		dialContext:           dialFn,
		tunnel:                tunnel,
		sem:                   make(chan struct{}, maxOpen),
	}, nil
}

func (p *connPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	conns := p.idle
	p.idle = nil
	p.mu.Unlock()

	for _, c := range conns {
		c.close()
	}
	if p.tunnel != nil {
		_ = p.tunnel.Close()
	}
	return nil
}

func (p *connPool) Do(ctx context.Context, args ...any) (respValue, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Retry once if a previously idle pooled connection was closed by the server.
	for attempt := 0; attempt < 2; attempt++ {
		c, fromPool, err := p.acquire(ctx)
		if err != nil {
			return respValue{}, err
		}
		val, err := p.execOnConn(ctx, c, args...)
		if err != nil {
			var rErr RedisError
			if errors.As(err, &rErr) {
				// Protocol stream is still aligned; return connection to pool.
				p.release(c, true)
				return val, err
			}
			// Transport / framing failure: discard connection.
			p.release(c, false)
			if fromPool && attempt == 0 && ctx.Err() == nil {
				continue
			}
			return respValue{}, err
		}
		p.release(c, true)
		return val, nil
	}
	return respValue{}, errors.New("redis: command failed after retry")
}

func (p *connPool) acquire(ctx context.Context) (*pooledConn, bool, error) {
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		<-p.sem
		return nil, false, errors.New("redis: connection pool closed")
	}

	now := time.Now()
	for len(p.idle) > 0 {
		n := len(p.idle) - 1
		c := p.idle[n]
		p.idle = p.idle[:n]
		if now.Sub(c.lastUsed) <= p.idleTimeout {
			p.mu.Unlock()
			return c, true, nil
		}
		c.close()
	}
	p.mu.Unlock()

	c, err := p.dial(ctx)
	if err != nil {
		<-p.sem
		return nil, false, err
	}
	return c, false, nil
}

func (p *connPool) release(c *pooledConn, reusable bool) {
	defer func() { <-p.sem }()
	if c == nil {
		return
	}
	if !reusable {
		c.close()
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || len(p.idle) >= p.maxIdle {
		c.close()
		return
	}
	c.lastUsed = time.Now()
	p.idle = append(p.idle, c)
}

func (p *connPool) dial(ctx context.Context) (*pooledConn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, p.dialTimeout)
	defer cancel()

	var (
		nc  net.Conn
		err error
	)
	if p.dialContext != nil {
		nc, err = p.dialContext(dialCtx, "tcp", p.cfg.addr)
	} else {
		dialer := &net.Dialer{Timeout: p.dialTimeout, KeepAlive: 30 * time.Second}
		nc, err = dialer.DialContext(dialCtx, "tcp", p.cfg.addr)
	}
	if err != nil {
		return nil, fmt.Errorf("redis: dial %s: %w", p.cfg.addr, err)
	}
	if p.cfg.tlsEnabled {
		host, _, _ := net.SplitHostPort(p.cfg.addr)
		tlsCfg := &tls.Config{
			MinVersion:         tls.VersionTLS12,
			ServerName:         host,
			InsecureSkipVerify: p.tlsInsecureSkipVerify,
		}
		tlsConn := tls.Client(nc, tlsCfg)
		if err := tlsConn.HandshakeContext(dialCtx); err != nil {
			_ = nc.Close()
			return nil, fmt.Errorf("redis: tls handshake %s: %w", p.cfg.addr, err)
		}
		nc = tlsConn
	}

	c := &pooledConn{
		netConn:  nc,
		br:       bufio.NewReaderSize(nc, 32*1024),
		bw:       bufio.NewWriterSize(nc, 16*1024),
		lastUsed: time.Now(),
	}

	// Authenticate if credentials are present.
	if p.cfg.password != "" || p.cfg.username != "" {
		var authErr error
		if p.cfg.username != "" && p.cfg.username != "default" {
			_, authErr = p.execOnConn(dialCtx, c, "AUTH", p.cfg.username, p.cfg.password)
		} else {
			_, authErr = p.execOnConn(dialCtx, c, "AUTH", p.cfg.password)
		}
		if authErr != nil {
			c.close()
			return nil, fmt.Errorf("redis: auth failed: %w", authErr)
		}
	}

	// Select logical DB if non-zero.
	if p.cfg.db > 0 {
		if _, err := p.execOnConn(dialCtx, c, "SELECT", p.cfg.db); err != nil {
			c.close()
			return nil, fmt.Errorf("redis: select db %d failed: %w", p.cfg.db, err)
		}
	}

	return c, nil
}

func (p *connPool) execOnConn(ctx context.Context, c *pooledConn, args ...any) (respValue, error) {
	writeDeadline := time.Now().Add(p.writeTimeout)
	readDeadline := time.Now().Add(p.readTimeout)
	if dl, ok := ctx.Deadline(); ok {
		if dl.Before(writeDeadline) {
			writeDeadline = dl
		}
		if dl.Before(readDeadline) {
			readDeadline = dl
		}
	}
	_ = c.netConn.SetWriteDeadline(writeDeadline)
	if err := writeRESPCommand(c.bw, args...); err != nil {
		return respValue{}, err
	}
	_ = c.netConn.SetReadDeadline(readDeadline)
	return readRESPValue(c.br)
}
