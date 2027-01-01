package transport

import (
	"context"
	"encoding/binary"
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
		UDPConnectionHandler(ctx, local, tunnel, logrus.New(), nil, 0, false, &active, mu)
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
	if _, err := peer.Read(make([]byte, 1)); err == nil {
		t.Fatal("tunnel peer was not closed when the handler stopped")
	} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatal("tunnel peer was not closed when the handler stopped")
	}
}

func TestTCPUDPFlowExpiresWhenNoTunnelConnectionArrives(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	server := NewTCPServer(ctx, &TcpConfig{ChannelSize: 1}, logrus.New())
	clientAddr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 12345}
	localConn := &LocalAcceptUDPConn{
		timeCreated: time.Now().UnixNano(),
		payload:     make(chan []byte, maxTCPUDPPayloadQueue),
		remoteAddr:  "127.0.0.1:53",
		clientAddr:  clientAddr,
		onClose:     func() { server.activeUDPFlows.Add(-1) },
	}
	server.activeUDPFlows.Add(1)
	active := map[string]*LocalAcceptUDPConn{clientAddr.String(): localConn}
	udpChan := make(chan *LocalAcceptUDPConn, 1)
	udpChan <- localConn
	mu := &sync.Mutex{}

	done := make(chan struct{})
	go func() {
		defer close(done)
		server.handleUDPLoop(udpChan, &active, mu)
	}()

	select {
	case _, ok := <-localConn.payload:
		if ok {
			t.Fatal("UDP flow payload channel remained open after tunnel wait timeout")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("UDP flow did not expire after waiting for tunnel capacity")
	}

	mu.Lock()
	_, stillTracked := active[clientAddr.String()]
	mu.Unlock()
	if stillTracked {
		t.Fatal("expired UDP flow remained in the active map")
	}
	if got := server.activeUDPFlows.Load(); got != 0 {
		t.Fatalf("active UDP flow count = %d, want 0", got)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("UDP flow handler loop did not stop after cancellation")
	}
}

func TestTCPToUDPIgnoresRemoteTimestampClockSkew(t *testing.T) {
	forwarder, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer forwarder.Close()

	receiver, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()

	stream, peer := net.Pipe()
	defer peer.Close()
	udp := &LocalAcceptUDPConn{
		listener:   forwarder,
		clientAddr: receiver.LocalAddr().(*net.UDPAddr),
	}

	writeDone := make(chan error, 1)
	go func() {
		packet := make([]byte, 4+2+3)
		binary.BigEndian.PutUint32(packet[:4], ^uint32(0)) // Deliberately far outside the local clock window.
		binary.BigEndian.PutUint16(packet[4:6], 3)
		copy(packet[6:], []byte("udp"))
		if _, err := peer.Write(packet); err != nil {
			writeDone <- err
			return
		}
		writeDone <- peer.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	handlerDone := make(chan struct{})
	go func() {
		tcpToUDP(ctx, stream, udp, logrus.New(), nil, 53, false, nil)
		close(handlerDone)
	}()

	_ = receiver.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	n, _, err := receiver.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("read forwarded UDP datagram: %v", err)
	}
	if string(buf[:n]) != "udp" {
		t.Fatalf("forwarded payload = %q, want %q", buf[:n], "udp")
	}
	if udp.IsCongested {
		t.Fatal("remote timestamp skew incorrectly marked the UDP flow congested")
	}
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("write TCP-carried UDP frame: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("TCP-carried UDP frame writer did not finish")
	}
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("TCP-to-UDP forwarding handler did not stop after stream close")
	}
}
