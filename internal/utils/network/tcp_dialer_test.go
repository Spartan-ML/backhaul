package network

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestTCPDialerReturnsSOOptErrors(t *testing.T) {
	if dialerTestIntSize() < 64 {
		t.Skip("requires a 64-bit int to provoke the invalid SO_SNDBUF value")
	}
	invalidBuffer := int(int64(1) << 31)

	_, err := attemptTcpDialer(context.Background(), "127.0.0.1:1", "", time.Second, time.Second, true, 0, 0, invalidBuffer, 0)
	if err == nil {
		t.Fatal("TCP dialer accepted an invalid SO_SNDBUF value")
	}
	if !strings.Contains(err.Error(), "SO_SNDBUF") {
		t.Fatalf("dialer error = %v, want SO_SNDBUF failure", err)
	}
}

func dialerTestIntSize() int {
	return 32 << (^uint(0) >> 63)
}
