package handlers

import (
	"context"
	"io"
	"net"
	"sync"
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
	local        net.Addr
	remote       net.Addr
	writeStarted chan struct{}
	writeOnce    sync.Once
}

func (c *addressedConn) LocalAddr() net.Addr  { return c.local }
func (c *addressedConn) RemoteAddr() net.Addr { return c.remote }

func (c *addressedConn) Write(p []byte) (int, error) {
	if c.writeStarted != nil {
		c.writeOnce.Do(func() { close(c.writeStarted) })
	}
	return c.Conn.Write(p)
}

func TestTCPConnectionHandlerStopsBlockedProxyHeaderOnCancellation(t *testing.T) {
	fromClient, fromHandler := newTCPPair(t)
	defer fromClient.Close()

	toHandler, toPeer := net.Pipe()
	defer toPeer.Close()
	writeStarted := make(chan struct{})
	to := &addressedConn{
		Conn:         toHandler,
		local:        fromHandler.LocalAddr(),
		remote:       fromHandler.RemoteAddr(),
		writeStarted: writeStarted,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		TCPConnectionHandler(ctx, true, fromHandler, to, logrus.New(), nil, 0, false)
	}()

	// Wait until the PROXY header write has started. The peer deliberately
	// does not read, so the write remains blocked until cancellation.
	select {
	case <-writeStarted:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("handler did not start writing the PROXY header")
	}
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
