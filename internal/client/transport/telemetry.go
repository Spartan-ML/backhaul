package transport

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
)

// updatePoolConnection keeps the legacy local pool gauge and the shared
// runtime telemetry gauge in sync.
func updatePoolConnection(manager *runtimecfg.Manager, counter *int32, delta int32) {
	atomic.AddInt32(counter, delta)
	if manager != nil {
		manager.Telemetry().AddActiveConnections(int(delta))
	}
}

// beginDialTelemetry records one pool dial attempt and returns callbacks for
// marking establishment successful or recording its failure exactly once.
func beginDialTelemetry(manager *runtimecfg.Manager) (markSuccess func(), recordFailure func()) {
	if manager == nil {
		return func() {}, func() {}
	}
	collector := manager.Telemetry()
	collector.RecordDialAttempt()
	succeeded := false
	return func() { succeeded = true }, func() {
		if !succeeded {
			collector.RecordDialFailure()
		}
	}
}

func sampleTransportTelemetry(manager *runtimecfg.Manager, demand float64) runtimecfg.Telemetry {
	if manager == nil {
		return runtimecfg.Telemetry{}
	}
	collector := manager.Telemetry()
	collector.SetConnectionDemand(demand)
	collector.SampleHostMetrics()
	return collector.Snapshot(time.Now())
}

func updateActiveStreams(manager *runtimecfg.Manager, delta int) {
	if manager != nil {
		manager.Telemetry().AddActiveStreams(delta)
	}
}

func waitRetryInterval(ctx context.Context, manager *runtimecfg.Manager, fallback time.Duration) bool {
	if ctx == nil {
		return false
	}

	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	interval := fallback
	var updates <-chan runtimecfg.Snapshot
	if manager != nil {
		updates = manager.Subscribe(waitCtx)
		if current := manager.Snapshot().Values.RetryInterval; current > 0 {
			interval = current
		}
	}
	if interval <= 0 {
		interval = time.Second
	}

	timer := time.NewTimer(interval)
	defer timer.Stop()

	resetTimer := func(next time.Duration) {
		if next <= 0 || next == interval {
			return
		}
		interval = next
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(interval)
	}

	for {
		select {
		case <-ctx.Done():
			return false
		case snapshot, ok := <-updates:
			if !ok {
				updates = nil
				continue
			}
			resetTimer(snapshot.Values.RetryInterval)
		case <-timer.C:
			// Close the narrow race where a revision is published as the timer
			// expires but its subscription event has not yet been selected.
			if manager != nil {
				latest := manager.Snapshot().Values.RetryInterval
				if latest > 0 && latest != interval {
					interval = latest
					timer.Reset(interval)
					continue
				}
			}
			return true
		}
	}
}
