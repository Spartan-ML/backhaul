package transport

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestTCPUDPListenerSetupFailureCancelsTransport(t *testing.T) {
	server := NewTCPServer(context.Background(), &TcpConfig{
		ChannelSize: 1,
	}, logrus.New())

	done := make(chan struct{})
	go func() {
		defer close(done)
		server.udpListener("not-a-valid-address", "53")
	}()

	select {
	case <-server.ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("UDP listener setup failure did not stop the transport")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("UDP listener did not return after setup failure")
	}
}

func TestTCPUDPConnectionHandlerStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	listener, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	tunnel, peer := net.Pipe()
	defer peer.Close()

	local := &LocalAcceptUDPConn{
		payload:    make(chan []byte, 1),
		listener:   listener,
		clientAddr: &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 12345},
	}
	active := map[string]*LocalAcceptUDPConn{local.clientAddr.String(): local}
	mu := &sync.Mutex{}
	done := make(chan struct{})

	go func() {
		UDPConnectionHandler(ctx, local, tunnel, logrus.New(), nil, 0, false, 100, &active, mu)
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TCP-carried UDP handler did not stop after cancellation")
	}

	if _, ok := <-local.payload; ok {
		t.Fatal("UDP payload channel remained open after handler exit")
	}
	mu.Lock()
	_, stillTracked := active[local.clientAddr.String()]
	mu.Unlock()
	if stillTracked {
		t.Fatal("UDP peer remained in the active flow map after handler exit")
	}

	// The remote side must observe that the forwarding stream was closed.
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err == nil || err == io.EOF {
		// EOF is expected; the conditional below intentionally only rejects nil.
	} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatal("tunnel peer was not closed when the handler stopped")
	}
}
