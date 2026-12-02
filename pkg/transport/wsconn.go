package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// WSNetConn wraps a *websocket.Conn as a full-duplex binary net.Conn
// so gRPC can tunnel cleanly through strict L7 HTTP proxies via WebSocket binary frames.
type WSNetConn struct {
	ws      *websocket.Conn
	readMu  sync.Mutex
	writeMu sync.Mutex
	reader  io.Reader
}

// WrapWebSocket adapts an active gorilla *websocket.Conn into a standard net.Conn.
func WrapWebSocket(ws *websocket.Conn) net.Conn {
	return &WSNetConn{ws: ws}
}

func (c *WSNetConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	for {
		if c.reader == nil {
			msgType, r, err := c.ws.NextReader()
			if err != nil {
				return 0, err
			}
			if msgType != websocket.BinaryMessage && msgType != websocket.TextMessage {
				continue
			}
			c.reader = r
		}

		n, err := c.reader.Read(p)
		if errors.Is(err, io.EOF) {
			c.reader = nil
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (c *WSNetConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if err := c.ws.WriteMessage(websocket.BinaryMessage, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *WSNetConn) Close() error {
	return c.ws.Close()
}

func (c *WSNetConn) LocalAddr() net.Addr {
	return c.ws.LocalAddr()
}

func (c *WSNetConn) RemoteAddr() net.Addr {
	return c.ws.RemoteAddr()
}

func (c *WSNetConn) SetDeadline(t time.Time) error {
	if err := c.ws.SetReadDeadline(t); err != nil {
		return err
	}
	return c.ws.SetWriteDeadline(t)
}

func (c *WSNetConn) SetReadDeadline(t time.Time) error {
	return c.ws.SetReadDeadline(t)
}

func (c *WSNetConn) SetWriteDeadline(t time.Time) error {
	return c.ws.SetWriteDeadline(t)
}

// DialWebSocketContext dials a WebSocket endpoint and returns a net.Conn suitable for grpc.WithContextDialer.
func DialWebSocketContext(ctx context.Context, rawURL string, headers http.Header, tlsCfg *tls.Config) (net.Conn, error) {
	dialer := websocket.Dialer{
		Proxy:            http.ProxyFromEnvironment,
		HandshakeTimeout: 15 * time.Second,
		TLSClientConfig:  tlsCfg,
	}
	ws, _, err := dialer.DialContext(ctx, rawURL, headers)
	if err != nil {
		return nil, err
	}
	return WrapWebSocket(ws), nil
}

type wsAddr string

func (a wsAddr) Network() string { return "ws" }
func (a wsAddr) String() string  { return string(a) }

// WSListener implements net.Listener by accepting incoming HTTP WebSocket upgrades,
// allowing a standard grpc.Server to serve gRPC over /grpc-ws without a separate port.
type WSListener struct {
	addr     net.Addr
	upgrader websocket.Upgrader
	connCh   chan net.Conn
	closeCh  chan struct{}
	once     sync.Once
}

// NewWSListener creates a WebSocket-backed net.Listener.
func NewWSListener(label string) *WSListener {
	if label == "" {
		label = "grpc-ws"
	}
	return &WSListener{
		addr: wsAddr(label),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  32 * 1024,
			WriteBufferSize: 32 * 1024,
			CheckOrigin:     func(r *http.Request) bool { return true },
		},
		connCh:  make(chan net.Conn, 64),
		closeCh: make(chan struct{}),
	}
}

// ServeHTTP upgrades an HTTP request to WebSocket and hands the resulting net.Conn to Accept().
func (l *WSListener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ws, err := l.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	conn := WrapWebSocket(ws)
	select {
	case l.connCh <- conn:
	case <-l.closeCh:
		_ = conn.Close()
	}
}

func (l *WSListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.connCh:
		return conn, nil
	case <-l.closeCh:
		return nil, net.ErrClosed
	}
}

func (l *WSListener) Close() error {
	l.once.Do(func() {
		close(l.closeCh)
	})
	return nil
}

func (l *WSListener) Addr() net.Addr {
	return l.addr
}
