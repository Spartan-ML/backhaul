package transport

import (
	"context"
	"testing"
)

func TestPoolCanGrowHonorsHardLimit(t *testing.T) {
	if !poolCanGrow(maxDynamicPoolConnections - 1) {
		t.Fatal("pool should be allowed to grow below the maximum")
	}
	if poolCanGrow(maxDynamicPoolConnections) {
		t.Fatal("pool should not grow at or beyond the maximum")
	}
}

func TestSignalPoolDecreaseIsNonblocking(t *testing.T) {
	queue := make(chan struct{}, 1)
	queue <- struct{}{}
	if signalPoolDecrease(context.Background(), queue) {
		t.Fatal("signalPoolDecrease succeeded with a full queue")
	}
}

func TestSignalPoolDecreaseHonorsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if signalPoolDecrease(ctx, make(chan struct{}, 1)) {
		t.Fatal("signalPoolDecrease succeeded after cancellation")
	}
}

func TestSignalPoolDecreaseQueuesSignal(t *testing.T) {
	queue := make(chan struct{}, 1)
	if !signalPoolDecrease(context.Background(), queue) {
		t.Fatal("signalPoolDecrease failed with available queue capacity")
	}
	if len(queue) != 1 {
		t.Fatalf("queued signals = %d, want 1", len(queue))
	}
}
