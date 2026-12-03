package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/ssh"

	"server-center/pkg/queuedriver"
)

// sshTunnel maintains a lazily dialed, auto-reconnecting SSH bastion client and exposes DialContext
// to tunnel Redis TCP connections through private VPC networks.
type sshTunnel struct {
	cfg         queuedriver.SSHConfig
	dialTimeout time.Duration
	rawDial     func(ctx context.Context, network, addr string) (net.Conn, error)

	mu     sync.Mutex
	client *ssh.Client
	closed bool
}

func newSSHTunnel(cfg queuedriver.SSHConfig, dialTimeout time.Duration, rawDial func(ctx context.Context, network, addr string) (net.Conn, error)) (*sshTunnel, error) {
	if err := ValidateSSHConfig(cfg); err != nil {
		return nil, err
	}
	if cfg.Port <= 0 {
		cfg.Port = 22
	}
	if dialTimeout <= 0 {
		dialTimeout = 10 * time.Second
	}
	return &sshTunnel{
		cfg:         cfg,
		dialTimeout: dialTimeout,
		rawDial:     rawDial,
	}, nil
}

// ValidateSSHConfig checks required SSH tunnel fields and private key parseability before connecting.
func ValidateSSHConfig(cfg queuedriver.SSHConfig) error {
	if !cfg.Enabled {
		return nil
	}
	if strings.TrimSpace(cfg.Host) == "" {
		return errors.New("ssh tunnel: host is required")
	}
	if cfg.Port < 0 || cfg.Port > 65535 {
		return fmt.Errorf("ssh tunnel: invalid port %d", cfg.Port)
	}
	if strings.TrimSpace(cfg.Username) == "" {
		return errors.New("ssh tunnel: username is required")
	}
	authType := normalizeSSHAuthType(cfg.AuthType, cfg.PrivateKey)
	switch authType {
	case queuedriver.SSHAuthPassword:
		if cfg.Password == "" {
			return errors.New("ssh tunnel: password is required")
		}
	case queuedriver.SSHAuthPrivateKey:
		if strings.TrimSpace(cfg.PrivateKey) == "" {
			return errors.New("ssh tunnel: private_key is required")
		}
		if _, err := parseSSHSigner(cfg.PrivateKey, cfg.Passphrase); err != nil {
			return fmt.Errorf("ssh tunnel: invalid private key: %w", err)
		}
	default:
		return fmt.Errorf("ssh tunnel: unsupported auth_type %q", cfg.AuthType)
	}
	return nil
}

func normalizeSSHAuthType(authType, privateKey string) string {
	t := strings.ToLower(strings.TrimSpace(authType))
	if t == "" {
		if strings.TrimSpace(privateKey) != "" {
			return queuedriver.SSHAuthPrivateKey
		}
		return queuedriver.SSHAuthPassword
	}
	return t
}

func parseSSHSigner(pemKey, passphrase string) (ssh.Signer, error) {
	keyBytes := []byte(strings.TrimSpace(pemKey))
	if passphrase != "" {
		return ssh.ParsePrivateKeyWithPassphrase(keyBytes, []byte(passphrase))
	}
	return ssh.ParsePrivateKey(keyBytes)
}

func (t *sshTunnel) buildClientConfig() (*ssh.ClientConfig, error) {
	authType := normalizeSSHAuthType(t.cfg.AuthType, t.cfg.PrivateKey)
	var authMethods []ssh.AuthMethod
	switch authType {
	case queuedriver.SSHAuthPassword:
		pw := t.cfg.Password
		authMethods = append(authMethods,
			ssh.Password(pw),
			// Fallback for OpenSSH servers configured with KbdInteractiveAuthentication instead of PasswordAuthentication.
			ssh.KeyboardInteractive(func(_, _ string, questions []string, _ []bool) ([]string, error) {
				answers := make([]string, len(questions))
				for i := range questions {
					answers[i] = pw
				}
				return answers, nil
			}),
		)
	case queuedriver.SSHAuthPrivateKey:
		signer, err := parseSSHSigner(t.cfg.PrivateKey, t.cfg.Passphrase)
		if err != nil {
			return nil, fmt.Errorf("ssh tunnel: parse private key: %w", err)
		}
		authMethods = append(authMethods, ssh.PublicKeys(signer))
	default:
		return nil, fmt.Errorf("ssh tunnel: unsupported auth_type %q", t.cfg.AuthType)
	}

	return &ssh.ClientConfig{
		User:            strings.TrimSpace(t.cfg.Username),
		Auth:            authMethods,
		HostKeyCallback: ssh.InsecureIgnoreHostKey(), // Bastion host key verification is intentionally relaxed for dynamic cloud hosts.
		Timeout:         t.dialTimeout,
	}, nil
}

func (t *sshTunnel) DialContext(ctx context.Context, network, targetAddr string) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Retry once if the cached SSH bastion connection went stale.
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		client, err := t.getOrDialClient(ctx)
		if err != nil {
			return nil, err
		}
		conn, err := dialViaSSHContext(ctx, client, network, targetAddr)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		t.resetClient(client)
		if ctx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("ssh tunnel forward to %s failed: %w", targetAddr, lastErr)
}

func dialViaSSHContext(ctx context.Context, client *ssh.Client, network, targetAddr string) (net.Conn, error) {
	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() {
		c, err := client.Dial(network, targetAddr)
		ch <- res{c: c, err: err}
	}()
	select {
	case r := <-ch:
		return r.c, r.err
	case <-ctx.Done():
		go func() {
			if r := <-ch; r.c != nil {
				_ = r.c.Close()
			}
		}()
		return nil, ctx.Err()
	}
}

func (t *sshTunnel) getOrDialClient(ctx context.Context) (*ssh.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, errors.New("ssh tunnel: closed")
	}
	if t.client != nil {
		return t.client, nil
	}

	sshCfg, err := t.buildClientConfig()
	if err != nil {
		return nil, err
	}
	bastionAddr := net.JoinHostPort(strings.TrimSpace(t.cfg.Host), strconv.Itoa(t.cfg.Port))
	dialCtx, cancel := context.WithTimeout(ctx, t.dialTimeout)
	defer cancel()

	var rawConn net.Conn
	if t.rawDial != nil {
		rawConn, err = t.rawDial(dialCtx, "tcp", bastionAddr)
	} else {
		dialer := &net.Dialer{Timeout: t.dialTimeout, KeepAlive: 30 * time.Second}
		rawConn, err = dialer.DialContext(dialCtx, "tcp", bastionAddr)
	}
	if err != nil {
		return nil, fmt.Errorf("ssh tunnel: dial bastion %s: %w", bastionAddr, err)
	}

	if dl, ok := dialCtx.Deadline(); ok {
		_ = rawConn.SetDeadline(dl)
	}
	cc, chans, reqs, err := ssh.NewClientConn(rawConn, bastionAddr, sshCfg)
	if err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("ssh tunnel: handshake/auth %s@%s failed: %w", t.cfg.Username, bastionAddr, err)
	}
	_ = rawConn.SetDeadline(time.Time{})

	client := ssh.NewClient(cc, chans, reqs)
	t.client = client
	return client, nil
}

func (t *sshTunnel) resetClient(stale *ssh.Client) {
	t.mu.Lock()
	if t.client == stale {
		t.client = nil
	}
	t.mu.Unlock()
	if stale != nil {
		_ = stale.Close()
	}
}

func (t *sshTunnel) Close() error {
	t.mu.Lock()
	t.closed = true
	c := t.client
	t.client = nil
	t.mu.Unlock()
	if c != nil {
		return c.Close()
	}
	return nil
}
