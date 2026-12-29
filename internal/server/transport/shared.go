package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const serverTLSHandshakeTimeout = 15 * time.Second

const defaultServerHeartbeatInterval = 30 * time.Second

func effectiveHeartbeatInterval(interval time.Duration) time.Duration {
	if interval <= 0 {
		return defaultServerHeartbeatInterval
	}
	return interval
}

type contextBoundConn struct {
	net.Conn
	stopClose func() bool
	closeOnce sync.Once
}

func (c *contextBoundConn) Close() error {
	c.closeOnce.Do(func() {
		if c.stopClose != nil {
			c.stopClose()
		}
	})
	return c.Conn.Close()
}

// completeServerTLSHandshake eagerly authenticates a newly accepted TLS
// tunnel before it consumes queue capacity. Its context-bound wrapper keeps
// sockets in tunnel queues and active handlers interruptible during shutdown.
func completeServerTLSHandshake(ctx context.Context, conn net.Conn, tlsConfig *tls.Config) (net.Conn, error) {
	if tlsConfig == nil {
		_ = conn.Close()
		return nil, fmt.Errorf("TLS configuration is required")
	}

	// Accept both TLS-wrapped listeners and raw TCP listeners. TCPMUX keeps
	// its listener raw so the handshake can be bounded and canceled here.
	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		tlsConn = tls.Server(conn, tlsConfig)
		conn = tlsConn
	}

	bound := &contextBoundConn{Conn: conn}
	bound.stopClose = context.AfterFunc(ctx, func() { _ = conn.Close() })

	handshakeCtx, cancel := context.WithTimeout(ctx, serverTLSHandshakeTimeout)
	err := tlsConn.HandshakeContext(handshakeCtx)
	cancel()
	if err != nil {
		_ = bound.Close()
		return nil, fmt.Errorf("complete mutual TLS handshake: %w", err)
	}
	if err := ctx.Err(); err != nil {
		_ = bound.Close()
		return nil, err
	}
	return bound, nil
}

type TunnelChannel struct {
	conn *websocket.Conn
	ping chan struct{}
	mu   *sync.Mutex
}

type LocalTCPConn struct {
	conn        net.Conn
	remoteAddr  string
	timeCreated int64
}

type LocalAcceptUDPConn struct {
	timeCreated int64
	payload     chan []byte
	remoteAddr  string
	listener    *net.UDPConn
	clientAddr  *net.UDPAddr
	IsCongested bool
	closeOnce   sync.Once
	onClose     func()
}

func (c *LocalAcceptUDPConn) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		if c.payload != nil {
			close(c.payload)
		}
		if c.onClose != nil {
			c.onClose()
		}
	})
}

type LocalUDPConn struct {
	key         string
	timeCreated int64
	payload     chan []byte
	remoteAddr  string
	listener    *net.UDPConn
	addr        *net.UDPAddr
}

type TunnelUDPConn struct {
	timeCreated int64
	payload     chan []byte
	conn        net.Conn
	key         string
	ping        chan struct{}
	done        chan struct{}
	mu          *sync.Mutex
	closeOnce   sync.Once
	stopClose   func() bool
}

func (c *TunnelUDPConn) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		if c.stopClose != nil {
			c.stopClose()
		}
		close(c.done)
		_ = c.conn.Close()
	})
}
