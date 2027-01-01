package transport

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/musix/backhaul/internal/utils"
	"github.com/musix/backhaul/internal/web"
	"github.com/sirupsen/logrus"
)

func TestTCPControlReconnectDoesNotCancelTransport(t *testing.T) {
	serverConn, peerConn := net.Pipe()
	defer peerConn.Close()
	ctx := context.Background()
	server := &TcpTransport{ctx: ctx, parentctx: ctx, controlChannel: serverConn, logger: logrus.New(), config: &TcpConfig{}, usageMonitor: web.NewDataStore("", ctx, "", false, "", logrus.New())}

	server.restartControlChannel(serverConn)

	if ctx.Err() != nil {
		t.Fatal("control reconnect cancelled the server transport context")
	}
	if server.getControlChannel() != nil {
		t.Fatal("failed control connection remained registered")
	}
	_ = peerConn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peerConn.Read(make([]byte, 1)); err == nil {
		t.Fatal("failed control connection was not closed")
	}
}

func TestTCPMuxControlReconnectDoesNotCancelTransport(t *testing.T) {
	serverConn, peerConn := net.Pipe()
	defer peerConn.Close()
	ctx := context.Background()
	server := &TcpMuxTransport{ctx: ctx, parentctx: ctx, controlChannel: serverConn, logger: logrus.New(), config: &TcpMuxConfig{}, usageMonitor: web.NewDataStore("", ctx, "", false, "", logrus.New())}

	server.restartControlChannel(serverConn)

	if ctx.Err() != nil {
		t.Fatal("control reconnect cancelled the server transport context")
	}
	if server.getControlChannel() != nil {
		t.Fatal("failed control connection remained registered")
	}
	_ = peerConn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peerConn.Read(make([]byte, 1)); err == nil {
		t.Fatal("failed control connection was not closed")
	}
}

func TestUDPControlReconnectDoesNotCancelTransport(t *testing.T) {
	serverConn, peerConn := net.Pipe()
	defer peerConn.Close()
	ctx := context.Background()
	server := &UdpTransport{ctx: ctx, parentctx: ctx, controlChannel: serverConn, logger: logrus.New(), config: &UdpConfig{}, usageMonitor: web.NewDataStore("", ctx, "", false, "", logrus.New())}

	server.restartControlChannel(serverConn)

	if ctx.Err() != nil {
		t.Fatal("control reconnect cancelled the server transport context")
	}
	if server.getControlChannel() != nil {
		t.Fatal("failed control connection remained registered")
	}
	_ = peerConn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peerConn.Read(make([]byte, 1)); err == nil {
		t.Fatal("failed control connection was not closed")
	}
}

func newTestWebSocketPair(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	upgraded := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		upgraded <- conn
	}))
	t.Cleanup(server.Close)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial test websocket: %v", err)
	}
	serverConn := <-upgraded
	t.Cleanup(func() {
		_ = client.Close()
		_ = serverConn.Close()
	})
	return serverConn, client
}

func TestWebSocketControlReconnectDoesNotCancelTransport(t *testing.T) {
	oldServer, _ := newTestWebSocketPair(t)
	newServer, _ := newTestWebSocketPair(t)
	ctx := context.Background()
	server := &WsTransport{ctx: ctx, parentctx: ctx, controlChannel: oldServer, logger: logrus.New(), config: &WsConfig{}, usageMonitor: web.NewDataStore("", ctx, "", false, "", logrus.New())}

	server.restartControlChannel(oldServer)
	server.controlMu.Lock()
	server.controlChannel = newServer
	server.controlMu.Unlock()

	if ctx.Err() != nil {
		t.Fatal("control reconnect cancelled the server transport context")
	}
	if server.getControlChannel() != newServer {
		t.Fatal("replacement control connection was not retained")
	}
}

func TestWSMuxControlReconnectDoesNotCancelTransport(t *testing.T) {
	oldServer, _ := newTestWebSocketPair(t)
	newServer, _ := newTestWebSocketPair(t)
	ctx := context.Background()
	server := &WsMuxTransport{ctx: ctx, parentctx: ctx, controlChannel: oldServer, logger: logrus.New(), config: &WsMuxConfig{}, usageMonitor: web.NewDataStore("", ctx, "", false, "", logrus.New())}

	server.restartControlChannel(oldServer)
	server.controlMu.Lock()
	server.controlChannel = newServer
	server.controlMu.Unlock()

	if ctx.Err() != nil {
		t.Fatal("control reconnect cancelled the server transport context")
	}
	if server.getControlChannel() != newServer {
		t.Fatal("replacement control connection was not retained")
	}
}

func TestInspectControlHandshakeReplaysHandshakeFrame(t *testing.T) {
	serverConn, peerConn := net.Pipe()
	defer serverConn.Close()
	defer peerConn.Close()
	go func() {
		_ = utils.SendBinaryTransportString(peerConn, "shared-token", utils.SG_Chan)
	}()

	isControl, replayed, err := inspectControlHandshake(serverConn)
	if err != nil {
		t.Fatalf("inspect control preamble: %v", err)
	}
	if !isControl {
		t.Fatal("control handshake was not identified")
	}
	message, transport, err := utils.ReceiveBinaryTransportString(replayed)
	if err != nil {
		t.Fatalf("read replayed control handshake: %v", err)
	}
	if message != "shared-token" || transport != utils.SG_Chan {
		t.Fatalf("replayed handshake = (%q, %d), want shared token and SG_Chan", message, transport)
	}
}

func TestInspectDataConnectionPreservesPrefetchedBytes(t *testing.T) {
	serverConn, peerConn := net.Pipe()
	defer serverConn.Close()
	defer peerConn.Close()
	want := []byte{0x53, 0x4d, 0x55, 0x58, 0x01, 0x02}
	go func() {
		_, _ = peerConn.Write(want)
	}()

	isControl, replayed, err := inspectControlHandshake(serverConn)
	if err != nil {
		t.Fatalf("inspect data preamble: %v", err)
	}
	if isControl {
		t.Fatal("ordinary data preamble was classified as a control handshake")
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(replayed, got); err != nil {
		t.Fatalf("read replayed data preamble: %v", err)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("replayed data preamble = %v, want %v", got, want)
		}
	}
}

func assertServerHandlerKeepsReplacement(t *testing.T, handler func(), closeOldPeer func() error, replacementStillCurrent func() bool) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		handler()
		close(done)
	}()
	if err := closeOldPeer(); err != nil {
		t.Fatalf("close old control peer: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not exit after its original control connection closed")
	}
	if !replacementStillCurrent() {
		t.Fatal("old control handler disturbed the replacement connection")
	}
}

func TestServerControlHandlersRemainBoundToOriginalConnection(t *testing.T) {
	ctx := context.Background()

	t.Run("TCP", func(t *testing.T) {
		oldConn, oldPeer := net.Pipe()
		newConn, newPeer := net.Pipe()
		defer newConn.Close()
		defer newPeer.Close()
		server := &TcpTransport{ctx: ctx, config: &TcpConfig{}, logger: logrus.New()}
		server.setControlChannel(newConn)
		assertServerHandlerKeepsReplacement(t, func() { server.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			return server.getControlChannel() == newConn
		})
	})

	t.Run("TCPMUX", func(t *testing.T) {
		oldConn, oldPeer := net.Pipe()
		newConn, newPeer := net.Pipe()
		defer newConn.Close()
		defer newPeer.Close()
		server := &TcpMuxTransport{ctx: ctx, config: &TcpMuxConfig{}, logger: logrus.New()}
		server.setControlChannel(newConn)
		assertServerHandlerKeepsReplacement(t, func() { server.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			return server.getControlChannel() == newConn
		})
	})

	t.Run("UDP", func(t *testing.T) {
		oldConn, oldPeer := net.Pipe()
		newConn, newPeer := net.Pipe()
		defer newConn.Close()
		defer newPeer.Close()
		server := &UdpTransport{ctx: ctx, config: &UdpConfig{}, logger: logrus.New()}
		server.setControlChannel(newConn)
		assertServerHandlerKeepsReplacement(t, func() { server.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			return server.getControlChannel() == newConn
		})
	})

	t.Run("WS", func(t *testing.T) {
		oldConn, oldPeer := newTestWebSocketPair(t)
		newConn, newPeer := newTestWebSocketPair(t)
		defer newConn.Close()
		defer newPeer.Close()
		server := &WsTransport{ctx: ctx, config: &WsConfig{}, logger: logrus.New()}
		server.setControlChannel(newConn)
		assertServerHandlerKeepsReplacement(t, func() { server.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			return server.getControlChannel() == newConn
		})
	})

	t.Run("WSMUX", func(t *testing.T) {
		oldConn, oldPeer := newTestWebSocketPair(t)
		newConn, newPeer := newTestWebSocketPair(t)
		defer newConn.Close()
		defer newPeer.Close()
		server := &WsMuxTransport{ctx: ctx, config: &WsMuxConfig{}, logger: logrus.New()}
		server.setControlChannel(newConn)
		assertServerHandlerKeepsReplacement(t, func() { server.channelHandler(oldConn) }, oldPeer.Close, func() bool {
			return server.getControlChannel() == newConn
		})
	})
}
