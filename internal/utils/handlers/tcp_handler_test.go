package handlers

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func newTCPPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server, err := listener.Accept()
	if err != nil {
		_ = client.Close()
		t.Fatal(err)
	}
	return client, server
}

func TestTCPConnectionHandlerPreservesHalfClose(t *testing.T) {
	fromClient, fromHandler := newTCPPair(t)
	toHandler, toService := newTCPPair(t)
	defer fromClient.Close()
	defer toService.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	handlerDone := make(chan struct{})
	go func() {
		defer close(handlerDone)
		TCPConnectionHandler(ctx, false, fromHandler, toHandler, logrus.New(), nil, 0, false)
	}()

	if _, err := fromClient.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := fromClient.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}

	request, err := io.ReadAll(toService)
	if err != nil {
		t.Fatalf("service read request: %v", err)
	}
	if string(request) != "request" {
		t.Fatalf("service received %q, want %q", request, "request")
	}

	if _, err := toService.Write([]byte("response")); err != nil {
		t.Fatal(err)
	}
	if err := toService.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}

	response, err := io.ReadAll(fromClient)
	if err != nil {
		t.Fatalf("client read response: %v", err)
	}
	if string(response) != "response" {
		t.Fatalf("client received %q, want %q", response, "response")
	}

	select {
	case <-handlerDone:
	case <-ctx.Done():
		t.Fatal("TCP handler did not finish after both half-closes")
	}
}


type addressedConn struct {
	net.Conn
	local  net.Addr
	remote net.Addr
}

func (c addressedConn) LocalAddr() net.Addr  { return c.local }
func (c addressedConn) RemoteAddr() net.Addr { return c.remote }

func TestTCPConnectionHandlerStopsBlockedProxyHeaderOnCancellation(t *testing.T) {
	fromClient, fromHandler := newTCPPair(t)
	defer fromClient.Close()

	toHandler, toPeer := net.Pipe()
	defer toPeer.Close()
	to := addressedConn{
		Conn:   toHandler,
		local:  fromHandler.LocalAddr(),
		remote: fromHandler.RemoteAddr(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		TCPConnectionHandler(ctx, true, fromHandler, to, logrus.New(), nil, 0, false)
	}()

	// The peer deliberately does not read the PROXY header, keeping the
	// initial stream write blocked until cancellation closes both sockets.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler remained blocked writing the PROXY header after cancellation")
	}
}

func TestTCPConnectionHandlerStopsOnContextCancellation(t *testing.T) {
	fromClient, fromHandler := newTCPPair(t)
	toHandler, toService := newTCPPair(t)
	defer fromClient.Close()
	defer toService.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		TCPConnectionHandler(ctx, false, fromHandler, toHandler, logrus.New(), nil, 0, false)
	}()
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not stop after context cancellation")
	}
}
