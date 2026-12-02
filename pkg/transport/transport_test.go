package transport

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type pipeListener struct {
	ch      chan net.Conn
	closeCh chan struct{}
	once    sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		ch:      make(chan net.Conn, 4),
		closeCh: make(chan struct{}),
	}
}

func (l *pipeListener) Dial() (net.Conn, error) {
	c1, c2 := net.Pipe()
	select {
	case l.ch <- c1:
		return c2, nil
	case <-l.closeCh:
		_ = c1.Close()
		_ = c2.Close()
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closeCh:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closeCh) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return wsAddr("pipe") }

func TestWSListenerAndConnRoundTrip(t *testing.T) {
	wsLn := NewWSListener("test-ws")
	defer wsLn.Close()

	httpLn := newPipeListener()
	httpSrv := &http.Server{Handler: wsLn}
	go func() {
		_ = httpSrv.Serve(httpLn)
	}()
	defer httpSrv.Close()

	// Echo server accepting upgraded net.Conn from WSListener
	go func() {
		conn, err := wsLn.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dialer := websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return httpLn.Dial()
		},
	}
	ws, _, err := dialer.DialContext(ctx, "ws://in-memory/grpc-ws", nil)
	if err != nil {
		t.Fatalf("websocket dial over pipe failed: %v", err)
	}
	clientConn := WrapWebSocket(ws)
	defer clientConn.Close()

	payload := bytes.Repeat([]byte("grpc-over-ws-binary-frame-"), 200)
	writeErrCh := make(chan error, 1)
	go func() {
		_, wErr := clientConn.Write(payload)
		writeErrCh <- wErr
	}()

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(clientConn, got); err != nil {
		t.Fatalf("ReadFull failed: %v", err)
	}
	if err := <-writeErrCh; err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %d bytes, want %d bytes", len(got), len(payload))
	}
}
