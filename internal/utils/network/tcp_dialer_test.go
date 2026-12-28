package network

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTCPDialerHonorsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := TcpDialer(ctx, "127.0.0.1:1", "", time.Second, time.Second, true, 2, 0, 0, 0)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("TCP dialer error = %v, want context.Canceled", err)
	}
}
