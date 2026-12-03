package redis

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/url"
	"testing"

	"golang.org/x/crypto/ssh"

	"server-center/pkg/queuedriver"
)

type directTCPIPPayload struct {
	DestAddr   string
	DestPort   uint32
	OriginAddr string
	OriginPort uint32
}

// bufferedPipe creates a pair of net.Conns backed by asynchronous write buffers (matching real TCP kernel buffers)
// so protocols like SSH whose version exchange writes before reading never deadlock on synchronous net.Pipe.
func bufferedPipe() (net.Conn, net.Conn) {
	c1, c2 := net.Pipe()
	return wrapBufferedConn(c1), wrapBufferedConn(c2)
}

type asyncWriteConn struct {
	net.Conn
	writeCh chan []byte
	done    chan struct{}
}

func wrapBufferedConn(c net.Conn) net.Conn {
	aw := &asyncWriteConn{
		Conn:    c,
		writeCh: make(chan []byte, 256),
		done:    make(chan struct{}),
	}
	go func() {
		defer close(aw.done)
		for chunk := range aw.writeCh {
			if _, err := aw.Conn.Write(chunk); err != nil {
				return
			}
		}
	}()
	return aw
}

func (a *asyncWriteConn) Write(p []byte) (int, error) {
	cp := append([]byte(nil), p...)
	select {
	case a.writeCh <- cp:
		return len(p), nil
	case <-a.done:
		return 0, io.ErrClosedPipe
	}
}

func (a *asyncWriteConn) Close() error {
	return a.Conn.Close()
}

// startInMemorySSHBastion starts a real golang.org/x/crypto/ssh server over bufferedPipe that forwards
// direct-tcpip channels to the given miniRedis server, verifying target private IP:port routing.
func startInMemorySSHBastion(t *testing.T, wantUser, wantPass string, wantPubKey ssh.PublicKey, expectedTarget string, targetRedis *miniRedis) func(context.Context, string, string) (net.Conn, error) {
	t.Helper()
	hostPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen host key: %v", err)
	}
	hostSigner, err := ssh.NewSignerFromKey(hostPriv)
	if err != nil {
		t.Fatalf("host signer: %v", err)
	}

	srvCfg := &ssh.ServerConfig{
		PasswordCallback: func(c ssh.ConnMetadata, pass []byte) (*ssh.Permissions, error) {
			if wantPass != "" && c.User() == wantUser && string(pass) == wantPass {
				return nil, nil
			}
			return nil, fmt.Errorf("password rejected for %q", c.User())
		},
		PublicKeyCallback: func(c ssh.ConnMetadata, pub ssh.PublicKey) (*ssh.Permissions, error) {
			if wantPubKey != nil && c.User() == wantUser && bytes.Equal(pub.Marshal(), wantPubKey.Marshal()) {
				return nil, nil
			}
			return nil, fmt.Errorf("pubkey rejected for %q", c.User())
		},
	}
	srvCfg.AddHostKey(hostSigner)

	return func(_ context.Context, _, _ string) (net.Conn, error) {
		clientPipe, serverPipe := bufferedPipe()
		go func() {
			defer serverPipe.Close()
			_, chans, reqs, err := ssh.NewServerConn(serverPipe, srvCfg)
			if err != nil {
				return
			}
			go ssh.DiscardRequests(reqs)
			for newChan := range chans {
				if newChan.ChannelType() != "direct-tcpip" {
					_ = newChan.Reject(ssh.UnknownChannelType, "unsupported channel")
					continue
				}
				var payload directTCPIPPayload
				if err := ssh.Unmarshal(newChan.ExtraData(), &payload); err != nil {
					_ = newChan.Reject(ssh.ConnectionFailed, "bad direct-tcpip payload")
					continue
				}
				dest := fmt.Sprintf("%s:%d", payload.DestAddr, payload.DestPort)
				if dest != expectedTarget {
					_ = newChan.Reject(ssh.Prohibited, "unexpected destination "+dest)
					continue
				}
				ch, chReqs, err := newChan.Accept()
				if err != nil {
					continue
				}
				go ssh.DiscardRequests(chReqs)
				redisClient, err := targetRedis.dialContext(context.Background(), "tcp", dest)
				if err != nil {
					_ = ch.Close()
					continue
				}
				go func() {
					defer ch.Close()
					defer redisClient.Close()
					go func() { _, _ = io.Copy(redisClient, ch) }()
					_, _ = io.Copy(ch, redisClient)
				}()
			}
		}()
		return clientPipe, nil
	}
}

func TestRedisDriverViaSSHTunnelPasswordAndPrivateKey(t *testing.T) {
	ctx := context.Background()
	// Redis password with special characters (@, #, :) to also verify URL-encoding roundtrip!
	redisPass := "p@ss#w0rd:10001!"
	srv := newMiniRedis(t, "", redisPass, false)
	srv.seedList(0, "laravel:queues:orders", `{"uuid":"ssh-job-1"}`)

	// Generate client RSA private key for private_key auth test.
	clientPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen client key: %v", err)
	}
	clientPub, err := ssh.NewPublicKey(&clientPriv.PublicKey)
	if err != nil {
		t.Fatalf("client pubkey: %v", err)
	}
	pemBlock := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(clientPriv),
	})

	const privateRedisAddr = "172.16.0.50:10001"
	bastionDial := startInMemorySSHBastion(t, "root", "bastionPass!", clientPub, privateRedisAddr, srv)

	// Build standard encoded Redis URI for private IP + special-char password.
	u := &url.URL{
		Scheme: "redis",
		User:   url.UserPassword("", redisPass),
		Host:   privateRedisAddr,
		Path:   "/0",
	}

	// 1. Test SSH tunnel with password auth.
	drvPass, err := NewDriver(Options{
		DSN:         u.String(),
		DialContext: bastionDial,
		SSH: &queuedriver.SSHConfig{
			Enabled:  true,
			Host:     "59.63.165.50",
			Port:     22,
			Username: "root",
			AuthType: queuedriver.SSHAuthPassword,
			Password: "bastionPass!",
		},
	})
	if err != nil {
		t.Fatalf("NewDriver SSH password failed: %v", err)
	}
	defer drvPass.Close()

	if err := drvPass.Ping(ctx); err != nil {
		t.Fatalf("Ping via SSH password tunnel failed: %v", err)
	}
	msgs, err := drvPass.PeekReady(ctx, "laravel:queues:orders", 0, 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("PeekReady via SSH tunnel failed: err=%v msgs=%+v", err, msgs)
	}

	// 2. Test SSH tunnel with private key auth.
	drvKey, err := NewDriver(Options{
		DSN:         u.String(),
		DialContext: bastionDial,
		SSH: &queuedriver.SSHConfig{
			Enabled:    true,
			Host:       "59.63.165.50",
			Port:       22,
			Username:   "root",
			AuthType:   queuedriver.SSHAuthPrivateKey,
			PrivateKey: string(pemBlock),
		},
	})
	if err != nil {
		t.Fatalf("NewDriver SSH key failed: %v", err)
	}
	defer drvKey.Close()

	if err := drvKey.Ping(ctx); err != nil {
		t.Fatalf("Ping via SSH private_key tunnel failed: %v", err)
	}

	// 3. Test SSH auth rejection returns clear error.
	drvBad, err := NewDriver(Options{
		DSN:         u.String(),
		DialContext: bastionDial,
		SSH: &queuedriver.SSHConfig{
			Enabled:  true,
			Host:     "59.63.165.50",
			Port:     22,
			Username: "root",
			AuthType: queuedriver.SSHAuthPassword,
			Password: "wrong-ssh-password",
		},
	})
	if err != nil {
		t.Fatalf("NewDriver SSH bad pass init failed: %v", err)
	}
	defer drvBad.Close()
	if err := drvBad.Ping(ctx); err == nil {
		t.Fatalf("expected SSH auth error with wrong password")
	}
}
