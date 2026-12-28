package transport

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestUDPDialerStopsOnCancellation(t *testing.T) {
	remote, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()

	tunnel, peer := net.Pipe()
	defer peer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)
		UDPDialer(ctx, tunnel, remote.LocalAddr().String(), logrus.New(), nil, 0, false)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("UDP forwarding did not stop after context cancellation")
	}
}

func TestUDPDialerHandlesInvalidRemoteAddressWithoutExitingProcess(t *testing.T) {
	tunnel, peer := net.Pipe()
	defer peer.Close()

	UDPDialer(context.Background(), tunnel, "invalid-udp-address", logrus.New(), nil, 0, false)

	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err == nil {
		t.Fatal("tunnel stream remained open after UDP setup failed")
	}
}


func TestUDPDialerHonorsAlreadyCancelledContext(t *testing.T) {
	tunnel, peer := net.Pipe()
	defer peer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	UDPDialer(ctx, tunnel, "127.0.0.1:53", logrus.New(), nil, 0, false)

	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err == nil {
		t.Fatal("tunnel stream remained open after an already-cancelled context")
	}
}
