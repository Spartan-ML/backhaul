package transport

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
)

// maxDynamicPoolConnections is a hard safety ceiling for adaptive connection
// pools. Configuration validation also ensures the initial pool fits this cap.
const maxDynamicPoolConnections = 128

func poolCanGrow(current int) bool {
	return current < maxDynamicPoolConnections
}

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

// signalPoolDecrease queues a request to suppress one replacement connection.
// It never blocks pool maintenance when the queue is full or the transport is
// shutting down.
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

// replenishPool restores the configured number of reserved tunnel workers after
// dial failures or unexpected tunnel exits. Attempts are bounded per maintenance
// tick so an endpoint that is continuously unavailable cannot create a tight loop.
func replenishPool(target int, inUse *int32, launch func() bool) int {
	if target < 0 {
		target = 0
	}
	if target > maxDynamicPoolConnections {
		target = maxDynamicPoolConnections
	}
	missing := target - int(atomic.LoadInt32(inUse))
	if missing <= 0 {
		return 0
	}
	launched := 0
	for attempts := 0; attempts < missing; attempts++ {
		if atomic.LoadInt32(inUse) >= int32(target) {
			break
		}
		if !launch() {
			break
		}
		launched++
	}
	return launched
}

func currentRuntimeValues(manager *runtimecfg.Manager, fallback runtimecfg.Values) runtimecfg.Values {
	if manager == nil {
		return fallback
	}
	return manager.Snapshot().Values
}

 // replenishPoolWithRecovery admits one replacement worker only when the
 // transport's recovery gate permits it. Unlike initial pool sizing, this path
 // is rate-limited after repeated dial failures.
func replenishPoolWithRecovery(target int, inUse *int32, launch func() bool, gate *recoveryGate, manager *runtimecfg.Manager, now time.Time) int {
	if target < 0 {
		target = 0
	}
	if target > maxDynamicPoolConnections {
		target = maxDynamicPoolConnections
	}
	if target-int(atomic.LoadInt32(inUse)) <= 0 || !gate.allow(now, manager) {
		return 0
	}
	if launch() {
		return 1
	}
	return 0
}
