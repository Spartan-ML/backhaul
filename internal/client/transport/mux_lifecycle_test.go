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

func TestTCPMuxControlHandlerStopsOnContextCancellation(t *testing.T) {
	control, peer := net.Pipe()
	defer peer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	transport := &TcpMuxTransport{
		ctx:            ctx,
		cancel:         cancel,
		controlChannel: control,
		logger:         logrus.New(),
		controlFlow:    make(chan struct{}, 1),
	}
	closeWhenContextDone(ctx, control)

	transport.launch(transport.channelHandler)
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
	defer clientSession.Close()

	var serverSession *smux.Session
	select {
	case serverSession = <-serverResult:
	case err := <-serverErr:
		t.Fatalf("create server SMUX session: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("server SMUX session did not initialize")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := &TcpMuxTransport{
		config:      &TcpMuxConfig{},
		smuxConfig:  cfg,
		ctx:         ctx,
		logger:      logrus.New(),
		poolConnections: 1,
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
	if got := atomic.LoadInt32(&transport.poolConnections); got != 0 {
		t.Fatalf("pool connections = %d, want 0", got)
	}
}
