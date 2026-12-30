package transport

import (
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
	return collector.Snapshot(time.Now())
}

func updateActiveStreams(manager *runtimecfg.Manager, delta int) {
	if manager != nil {
		manager.Telemetry().AddActiveStreams(delta)
	}
}
