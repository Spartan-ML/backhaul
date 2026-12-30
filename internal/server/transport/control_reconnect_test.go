package transport

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

func TestTCPControlReconnectDoesNotCancelTransport(t *testing.T) {
	serverConn, peerConn := net.Pipe()
	defer peerConn.Close()
	ctx := context.Background()
	server := &TcpTransport{ctx: ctx, parentctx: ctx, controlChannel: serverConn, logger: logrus.New()}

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
	server := &TcpMuxTransport{ctx: ctx, parentctx: ctx, controlChannel: serverConn, logger: logrus.New()}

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
	server := &UdpTransport{ctx: ctx, parentctx: ctx, controlChannel: serverConn, logger: logrus.New()}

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
		conn, err := (websocket.Upgrader{}).Upgrade(w, r, nil)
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
	server := &WsTransport{ctx: ctx, parentctx: ctx, controlChannel: oldServer, logger: logrus.New()}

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
	server := &WsMuxTransport{ctx: ctx, parentctx: ctx, controlChannel: oldServer, logger: logrus.New()}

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
