package transport

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestDTLSUDPFlowExpiresWhenNoAssociationArrives(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := NewUDPServer(ctx, &UdpConfig{ChannelSize: 1}, logrus.New())
	addr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 12345}
	localConn := &LocalUDPConn{
		key:         "127.0.0.1:5000|127.0.0.1:12345",
		timeCreated: time.Now().UnixMilli(),
		payload:     make(chan []byte, maxDTLSPayloadQueue),
		addr:        addr,
		remoteAddr:  "127.0.0.1:53",
	}
	active := map[string]*LocalUDPConn{addr.String(): localConn}
	server.activeMu.Lock()
	server.activeLocalFlows[localConn.key] = struct{}{}
	server.activeMu.Unlock()

	udpChan := make(chan *LocalUDPConn, 1)
	udpChan <- localConn
	mu := &sync.Mutex{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.handleLoop(udpChan, &active, mu)
	}()

	select {
	case _, ok := <-localConn.payload:
		if ok {
			t.Fatal("UDP payload channel remained open after association wait timeout")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("UDP flow did not expire while waiting for DTLS capacity")
	}

	mu.Lock()
	_, stillTracked := active[addr.String()]
	mu.Unlock()
	if stillTracked {
		t.Fatal("expired UDP peer remained in the active connection map")
	}
	server.activeMu.Lock()
	_, stillReserved := server.activeLocalFlows[localConn.key]
	server.activeMu.Unlock()
	if stillReserved {
		t.Fatal("expired UDP flow remained in the transport-wide flow set")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("DTLS UDP handler loop did not stop after cancellation")
	}
}

func TestDTLSUDPListenerSetupFailureCancelsTransport(t *testing.T) {
	server := NewUDPServer(context.Background(), &UdpConfig{ChannelSize: 1}, logrus.New())

	done := make(chan struct{})
	go func() {
		defer close(done)
		server.localListener("not-a-valid-address", "53")
	}()

	select {
	case <-server.ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("invalid local UDP listener did not stop the transport")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("UDP listener did not return after setup failure")
	}
}


type contextHandshakeConn struct {
	net.Conn
	started chan struct{}
}

func (c *contextHandshakeConn) HandshakeContext(ctx context.Context) error {
	close(c.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestCompleteDTLSHandshakeHonorsTransportCancellation(t *testing.T) {
	raw, peer := net.Pipe()
	defer peer.Close()
	conn := &contextHandshakeConn{Conn: raw, started: make(chan struct{})}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- completeDTLSHandshake(ctx, conn)
	}()

	select {
	case <-conn.started:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("DTLS handshake was not started")
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("DTLS handshake error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("DTLS handshake did not stop after transport cancellation")
	}
}

func TestCompleteDTLSHandshakeRejectsUnexpectedConnection(t *testing.T) {
	raw, peer := net.Pipe()
	defer raw.Close()
	defer peer.Close()

	if err := completeDTLSHandshake(context.Background(), raw); err == nil {
		t.Fatal("non-DTLS connection was accepted")
	}
}
