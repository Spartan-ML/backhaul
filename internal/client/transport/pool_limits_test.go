package transport

import (
	"context"
	"sync"
	"sync/atomic"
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

func TestReservePoolSlotHonorsHardLimit(t *testing.T) {
	var inUse int32
	for i := 0; i < maxDynamicPoolConnections; i++ {
		if !reservePoolSlot(&inUse) {
			t.Fatalf("reservation %d was rejected below the limit", i+1)
		}
	}
	if reservePoolSlot(&inUse) {
		t.Fatal("reservation succeeded beyond the hard limit")
	}
	releasePoolSlot(&inUse)
	if !reservePoolSlot(&inUse) {
		t.Fatal("released slot could not be reserved again")
	}
}

func TestReservePoolSlotIsSafeUnderConcurrency(t *testing.T) {
	var inUse int32
	var accepted int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < maxDynamicPoolConnections*4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if reservePoolSlot(&inUse) {
				atomic.AddInt32(&accepted, 1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := atomic.LoadInt32(&accepted); got != maxDynamicPoolConnections {
		t.Fatalf("successful reservations = %d, want %d", got, maxDynamicPoolConnections)
	}
	if got := atomic.LoadInt32(&inUse); got != maxDynamicPoolConnections {
		t.Fatalf("slots in use = %d, want %d", got, maxDynamicPoolConnections)
	}
	for i := int32(0); i < maxDynamicPoolConnections; i++ {
		releasePoolSlot(&inUse)
	}
	if got := atomic.LoadInt32(&inUse); got != 0 {
		t.Fatalf("slots after cleanup = %d, want 0", got)
	}
}
