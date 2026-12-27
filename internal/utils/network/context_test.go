package network

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestSleepContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if SleepContext(ctx, time.Hour) {
		t.Fatal("SleepContext returned true after cancellation")
	}
}

func TestAcceptContextCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := AcceptContext(ctx, listener)
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("AcceptContext error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptContext did not unblock after cancellation")
	}
}
