package transport

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/xtaci/smux"
)

func newTestSMUXSessionPair(t *testing.T) (*smux.Session, *smux.Session) {
	t.Helper()

	serverConn, clientConn := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.KeepAliveInterval = 50 * time.Millisecond
	cfg.KeepAliveTimeout = 200 * time.Millisecond

	serverResult := make(chan *smux.Session, 1)
	serverErr := make(chan error, 1)
	go func() {
		session, err := smux.Server(serverConn, cfg)
		if err != nil {
			serverErr <- err
			return
		}
		serverResult <- session
	}()

	clientSession, err := smux.Client(clientConn, cfg)
	if err != nil {
		_ = serverConn.Close()
		_ = clientConn.Close()
		t.Fatalf("create client SMUX session: %v", err)
	}

	var serverSession *smux.Session
	select {
	case serverSession = <-serverResult:
	case err := <-serverErr:
		t.Fatalf("create server SMUX session: %v", err)
	case <-time.After(2 * time.Second):
		_ = clientSession.Close()
		t.Fatal("server SMUX session did not initialize")
	}
	return serverSession, clientSession
}

func TestTCPMuxSessionHandlerExitsWhenSessionCloses(t *testing.T) {
	serverSession, clientSession := newTestSMUXSessionPair(t)
	defer clientSession.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &TcpMuxTransport{
		config:         &TcpMuxConfig{MuxCon: 1},
		ctx:            ctx,
		logger:         logrus.New(),
		localChannel:   make(chan LocalTCPConn),
		sessionCounter: 1,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		transport.handleSession(serverSession)
	}()

	if err := clientSession.Close(); err != nil {
		t.Fatalf("close client SMUX session: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TCPMUX session handler did not exit after peer session closed")
	}
	if got := atomic.LoadInt32(&transport.sessionCounter); got != 0 {
		t.Fatalf("TCPMUX session counter = %d, want 0", got)
	}
}

func TestWSMuxSessionHandlerExitsWhenSessionCloses(t *testing.T) {
	serverSession, clientSession := newTestSMUXSessionPair(t)
	defer clientSession.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &WsMuxTransport{
		config:         &WsMuxConfig{MuxCon: 1},
		ctx:            ctx,
		logger:         logrus.New(),
		localChannel:   make(chan LocalTCPConn),
		sessionCounter: 1,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		transport.handleSession(serverSession)
	}()

	if err := clientSession.Close(); err != nil {
		t.Fatalf("close client SMUX session: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WSMUX session handler did not exit after peer session closed")
	}
	if got := atomic.LoadInt32(&transport.sessionCounter); got != 0 {
		t.Fatalf("WSMUX session counter = %d, want 0", got)
	}
}
