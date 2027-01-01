package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/utils/network"
	"github.com/sirupsen/logrus"
)

const serverTLSHandshakeTimeout = 15 * time.Second

const defaultServerHeartbeatInterval = 30 * time.Second

func effectiveHeartbeatInterval(interval time.Duration) time.Duration {
	if interval <= 0 {
		return defaultServerHeartbeatInterval
	}
	return interval
}

// handshakeLimitedListener bounds connections accepted by an HTTP server
// until their TLS handshake and request headers have completed. ConnState
// releases each reservation on StateActive or StateClosed.
type handshakeLimitedListener struct {
	net.Listener
	ctx     context.Context
	limiter *handshakeLimiter
	mu      sync.Mutex
	pending map[net.Conn]struct{}
}

func newHandshakeLimitedListener(ctx context.Context, listener net.Listener, limit int) *handshakeLimitedListener {
	return &handshakeLimitedListener{
		Listener: listener,
		ctx:      ctx,
		limiter:  newHandshakeLimiter(limit),
		pending:  make(map[net.Conn]struct{}),
	}
}

func (l *handshakeLimitedListener) Accept() (net.Conn, error) {
	select {
	case l.limiter.slots <- struct{}{}:
	case <-l.ctx.Done():
		return nil, net.ErrClosed
	}

	conn, err := l.Listener.Accept()
	if err != nil {
		l.limiter.Release()
		return nil, err
	}
	l.mu.Lock()
	l.pending[conn] = struct{}{}
	l.mu.Unlock()
	return conn, nil
}

func (l *handshakeLimitedListener) Release(conn net.Conn) {
	l.mu.Lock()
	if _, exists := l.pending[conn]; exists {
		delete(l.pending, conn)
		l.limiter.Release()
	}
	l.mu.Unlock()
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

// CloseWrite preserves TCP half-close semantics through the context-bound
// wrapper while leaving the read direction available for the reverse copy.
func (c *contextBoundConn) CloseWrite() error {
	if closeWriter, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return closeWriter.CloseWrite()
	}
	return c.Close()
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

func tcpRTTAcknowledgementCode(negotiated bool) byte {
	if negotiated {
		return utils.SG_Ping
	}
	return utils.SG_RTT
}

func controlHandshakeCapability(manager *runtimecfg.Manager) byte {
	if manager != nil {
		return utils.SG_RuntimeUpdateV3
	}
	return utils.SG_Chan
}

func tcpControlHandshakeCapability(manager *runtimecfg.Manager) byte {
	if manager != nil {
		// V4 advertises the distinct SG_Ping RTT acknowledgement protocol.
		return utils.SG_RuntimeUpdateV4
	}
	return utils.SG_Chan
}

const peerHostMetricsSampleInterval = 10 * time.Second

// runPeerHostMetricsPublisher sends fresh server-host measurements to the
// authenticated client until the owning transport cycle is cancelled. The
// caller runs it in the transport's tracked worker group.
func runPeerHostMetricsPublisher(ctx context.Context, manager *runtimecfg.Manager, logger *logrus.Logger) {
	if ctx == nil || manager == nil {
		return
	}
	ticker := time.NewTicker(peerHostMetricsSampleInterval)
	defer ticker.Stop()
	coordinator := manager.PeerCoordinator()
	telemetry := manager.Telemetry()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !coordinator.Connected() {
				continue
			}
			telemetry.SampleHostMetrics()
			if err := coordinator.PublishHostMetrics(telemetry.HostMetricsSnapshot()); err != nil &&
				!errors.Is(err, runtimecfg.ErrPeerUnavailable) && logger != nil {
				logger.Warnf("failed to publish server host telemetry: %v", err)
			}
		}
	}
}

func applyRuntimeTCPOptions(conn net.Conn, manager *runtimecfg.Manager, fallback runtimecfg.Values) error {
	tcpConn := network.UnderlyingTCPConn(conn)
	if tcpConn == nil {
		return fmt.Errorf("connection %T does not expose a TCP socket", conn)
	}
	values := fallback
	if manager != nil {
		values = manager.Snapshot().Values
	}
	return network.ApplyTCPOptions(
		tcpConn,
		values.KeepAlive,
		values.SocketReceiveBuffer,
		values.SocketSendBuffer,
		values.MSS,
	)
}
