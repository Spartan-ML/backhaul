package transport

import (
	"context"
	"sync/atomic"

	"github.com/musix/backhaul/internal/runtimecfg"
)

// maxDynamicPoolConnections is a hard safety ceiling for adaptive connection
// pools. Configuration validation also ensures the initial pool fits this cap.
const maxDynamicPoolConnections = 128

func poolCanGrow(current int) bool {
	return current < maxDynamicPoolConnections
}

// signalPoolDecrease queues a request to suppress one replacement connection.
// It never blocks pool maintenance when the queue is full or the transport is
// shutting down.
// clearPoolDecreaseSignals discards reductions that have become stale after
// demand or the configured target grows again.
func clearPoolDecreaseSignals(controlFlow chan struct{}) {
	for {
		select {
		case <-controlFlow:
		default:
			return
		}
	}
}

func signalPoolDecrease(ctx context.Context, controlFlow chan<- struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	default:
	}
	select {
	case controlFlow <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	default:
		return false
	}
}

// reservePoolSlot atomically reserves one place in the transport-wide tunnel
// budget. It includes connections still dialing, not only established ones.
func reservePoolSlot(inUse *int32) bool {
	for {
		current := atomic.LoadInt32(inUse)
		if current >= maxDynamicPoolConnections {
			return false
		}
		if atomic.CompareAndSwapInt32(inUse, current, current+1) {
			return true
		}
	}
}

func releasePoolSlot(inUse *int32) {
	atomic.AddInt32(inUse, -1)
}

func resizePool(ctx context.Context, current, desired int, controlFlow chan struct{}, launch func() bool) int {
	if desired < 0 {
		desired = 0
	}
	if desired > maxDynamicPoolConnections {
		desired = maxDynamicPoolConnections
	}
	if current < desired {
		clearPoolDecreaseSignals(controlFlow)
	}
	for current < desired && poolCanGrow(current) && launch() {
		current++
	}
	for current > desired && signalPoolDecrease(ctx, controlFlow) {
		current--
	}
	return current
}

func currentRuntimeValues(manager *runtimecfg.Manager, fallback runtimecfg.Values) runtimecfg.Values {
	if manager == nil {
		return fallback
	}
	return manager.Snapshot().Values
}
