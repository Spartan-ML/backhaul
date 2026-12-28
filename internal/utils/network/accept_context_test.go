package network

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestAcceptContextStopsWhenCancelled(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := AcceptContext(ctx, listener)
		result <- err
	}()

	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("AcceptContext error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptContext did not unblock after cancellation")
	}
}

func TestAcceptContextReturnsAcceptedConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type acceptResult struct {
		conn net.Conn
		err  error
	}
	result := make(chan acceptResult, 1)
	go func() {
		conn, err := AcceptContext(ctx, listener)
		result <- acceptResult{conn: conn, err: err}
	}()

	client, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial listener: %v", err)
	}
	defer client.Close()

	select {
	case accepted := <-result:
		if accepted.err != nil {
			t.Fatalf("AcceptContext: %v", accepted.err)
		}
		if accepted.conn == nil {
			t.Fatal("AcceptContext returned a nil connection")
		}
		accepted.conn.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptContext did not return the accepted connection")
	}
}
