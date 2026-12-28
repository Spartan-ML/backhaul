package transport

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestPoolReservationSustainedConcurrentChurn(t *testing.T) {
	var inUse int32
	var peak int32
	const workers = 256
	const iterations = 2000

	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iterations; i++ {
				if !reservePoolSlot(&inUse) {
					continue
				}
				current := atomic.LoadInt32(&inUse)
				for previous := atomic.LoadInt32(&peak); current > previous; previous = atomic.LoadInt32(&peak) {
					if atomic.CompareAndSwapInt32(&peak, previous, current) {
						break
					}
				}
				releasePoolSlot(&inUse)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt32(&inUse); got != 0 {
		t.Fatalf("pool slots after concurrent churn = %d, want 0", got)
	}
	if got := atomic.LoadInt32(&peak); got > maxDynamicPoolConnections {
		t.Fatalf("peak pool slots = %d, exceeds hard limit %d", got, maxDynamicPoolConnections)
	}
}
