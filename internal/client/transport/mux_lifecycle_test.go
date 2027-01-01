package transport

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

func TestTCPMuxControlHandlerStopsOnContextCancellation(t *testing.T) {
	control, peer := net.Pipe()
	defer peer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	transport := &TcpMuxTransport{
		config:         &TcpMuxConfig{},
		ctx:            ctx,
		cancel:         cancel,
		controlChannel: control,
		logger:         logrus.New(),
		controlFlow:    make(chan struct{}, 1),
	}
	closeWhenContextDone(ctx, control)

	transport.launch(func() { transport.channelHandler(control) })
	done := make(chan struct{})
	go func() {
		transport.wg.Wait()
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TCPMUX control handler did not stop after context cancellation")
	}
	_ = control.Close()
}

func TestTCPMuxSessionHandlerExitsWhenPeerSessionCloses(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.KeepAliveInterval = 50 * time.Millisecond
	cfg.KeepAliveTimeout = 200 * time.Millisecond

	clientSession, err := smux.Client(clientConn, cfg)
	if err != nil {
		_ = serverConn.Close()
		_ = clientConn.Close()
		t.Fatalf("create client SMUX session: %v", err)
	}
	defer clientSession.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &TcpMuxTransport{
		config:          &TcpMuxConfig{},
		smuxConfig:      cfg,
		ctx:             ctx,
		logger:          logrus.New(),
		poolConnections: 1,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		transport.handleSession(serverConn)
	}()

	if err := clientSession.Close(); err != nil {
		t.Fatalf("close client SMUX session: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TCPMUX session handler did not exit after peer session closed")
	}
	if got := atomic.LoadInt32(&transport.poolConnections); got != 0 {
		t.Fatalf("pool connections = %d, want 0", got)
	}
}

func newTestWebSocketPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()

	serverConnCh := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
	}))
	t.Cleanup(server.Close)

	url := "ws" + strings.TrimPrefix(server.URL, "http")
	clientConn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial test websocket: %v", err)
	}
	t.Cleanup(func() { _ = clientConn.Close() })

	select {
	case serverConn := <-serverConnCh:
		t.Cleanup(func() { _ = serverConn.Close() })
		return serverConn, clientConn
	case <-time.After(2 * time.Second):
		t.Fatal("websocket server did not accept the client")
		return nil, nil
	}
}

func TestWSControlHandlerStopsOnContextCancellation(t *testing.T) {
	control, _ := newTestWebSocketPair(t)
	ctx, cancel := context.WithCancel(context.Background())
	transport := &WsTransport{
		config:         &WsConfig{},
		ctx:            ctx,
		cancel:         cancel,
		controlChannel: control,
		logger:         logrus.New(),
		controlFlow:    make(chan struct{}, 1),
	}
	closeWhenContextDone(ctx, control)

	transport.launch(func() { transport.channelHandler(control) })
	done := make(chan struct{})
	go func() {
		transport.wg.Wait()
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WS control handler did not stop after context cancellation")
	}
}

func TestWSMuxControlHandlerStopsOnContextCancellation(t *testing.T) {
	control, _ := newTestWebSocketPair(t)
	ctx, cancel := context.WithCancel(context.Background())
	transport := &WsMuxTransport{
		config:         &WsMuxConfig{},
		ctx:            ctx,
		cancel:         cancel,
		controlChannel: control,
		logger:         logrus.New(),
		controlFlow:    make(chan struct{}, 1),
	}
	closeWhenContextDone(ctx, control)

	transport.launch(func() { transport.channelHandler(control) })
	done := make(chan struct{})
	go func() {
		transport.wg.Wait()
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WSMUX control handler did not stop after context cancellation")
	}
}

func TestWSMuxSessionHandlerExitsWhenPeerSessionCloses(t *testing.T) {
	serverConn, clientConn := newTestWebSocketPair(t)
	cfg := smux.DefaultConfig()
	cfg.KeepAliveInterval = 50 * time.Millisecond
	cfg.KeepAliveTimeout = 200 * time.Millisecond

	clientSession, err := smux.Client(clientConn.NetConn(), cfg)
	if err != nil {
		t.Fatalf("create client SMUX session: %v", err)
	}
	defer clientSession.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &WsMuxTransport{
		config:          &WsMuxConfig{},
		smuxConfig:      cfg,
		ctx:             ctx,
		logger:          logrus.New(),
		poolConnections: 1,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		transport.handleSession(serverConn)
	}()

	if err := clientSession.Close(); err != nil {
		t.Fatalf("close client SMUX session: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WSMUX session handler did not exit after peer session closed")
	}
	if got := atomic.LoadInt32(&transport.poolConnections); got != 0 {
		t.Fatalf("pool connections = %d, want 0", got)
	}
}

func TestTCPControlHandlerStopsOnContextCancellation(t *testing.T) {
	control, peer := net.Pipe()
	defer peer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	transport := &TcpTransport{
		config:         &TcpConfig{},
		ctx:            ctx,
		cancel:         cancel,
		controlChannel: control,
		logger:         logrus.New(),
		controlFlow:    make(chan struct{}, 1),
	}
	context.AfterFunc(ctx, func() { _ = control.Close() })

	transport.launch(func() { transport.channelHandler(control) })
	done := make(chan struct{})
	go func() {
		transport.wg.Wait()
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TCP control handler did not stop after context cancellation")
	}
	_ = control.Close()
}

func TestUDPControlHandlerStopsOnContextCancellation(t *testing.T) {
	control, peer := net.Pipe()
	defer peer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	transport := &UdpTransport{
		config:         &UdpConfig{},
		ctx:            ctx,
		cancel:         cancel,
		controlChannel: control,
		logger:         logrus.New(),
		controlFlow:    make(chan struct{}, 1),
	}
	context.AfterFunc(ctx, func() { _ = control.Close() })

	transport.launch(func() { transport.channelHandler(control) })
	done := make(chan struct{})
	go func() {
		transport.wg.Wait()
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("UDP control handler did not stop after context cancellation")
	}
	_ = control.Close()
}
