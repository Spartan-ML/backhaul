//go:build !windows

package network

import (
	"strings"
	"testing"
	"time"
)

func TestListenWithBuffersReturnsSOOptErrors(t *testing.T) {
	if listenerTestIntSize() < 64 {
		t.Skip("requires a 64-bit int to provoke the invalid SO_SNDBUF value")
	}
	invalidBuffer := int(int64(1) << 31)

	_, err := ListenWithBuffers("tcp", "127.0.0.1:0", 0, invalidBuffer, 0, time.Second, false)
	if err == nil {
		t.Fatal("listener accepted an invalid SO_SNDBUF value")
	}
	if !strings.Contains(err.Error(), "SO_SNDBUF") {
		t.Fatalf("listener error = %v, want SO_SNDBUF failure", err)
	}
}

func TestListenWithBuffersReturnsMSSFailure(t *testing.T) {
	if listenerTestIntSize() < 64 {
		t.Skip("requires a 64-bit int to provoke the invalid MSS value")
	}
	invalidMSS := int(int64(1) << 31)
	_, err := ListenWithBuffers("tcp", "127.0.0.1:0", 0, 0, invalidMSS, time.Second, false)
	if err == nil {
		t.Fatal("listener accepted an invalid MSS value")
	}
	if !strings.Contains(err.Error(), "MSS") {
		t.Fatalf("listener error = %v, want MSS failure", err)
	}
}

func listenerTestIntSize() int {
	return 32 << (^uint(0) >> 63)
}
