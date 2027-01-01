package transport

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
	"github.com/sirupsen/logrus"
)

// telemetryCollector returns nil when adaptive runtime settings are not
// configured, keeping optional telemetry transparent to transport operation.
func telemetryCollector(manager *runtimecfg.Manager) *runtimecfg.TelemetryCollector {
	if manager == nil {
		return nil
	}
	return manager.Telemetry()
}

// completeEndpointAttemptFailure does not penalize an endpoint when a dial
// failed because the owning transport was cancelled or shut down.
func completeEndpointAttemptFailure(ctx context.Context, selector *EndpointSelector, attempt EndpointAttempt, manager *runtimecfg.Manager) {
	if selector == nil {
		return
	}
	if ctx != nil && ctx.Err() != nil {
		selector.ReleaseAttempt(attempt)
		return
	}
	selector.CompleteFailure(attempt, time.Now(), manager)
}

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
func beginDialTelemetry(manager *runtimecfg.Manager, gate *recoveryGate, logger *logrus.Logger, transport string) (markSuccess func(), recordFailure func()) {
	var collector *runtimecfg.TelemetryCollector
	if manager != nil {
		collector = manager.Telemetry()
		collector.RecordDialAttempt()
	}
	var outcome sync.Once
	markSuccess = func() {
		outcome.Do(func() {
			if gate != nil {
				previous := gate.diagnostics(time.Now())
				gate.recordSuccess()
				if previous.ConsecutiveFailures > 0 && logger != nil {
					logger.WithFields(logrus.Fields{"event": "pool_recovery_reset", "transport": transport, "previous_failures": previous.ConsecutiveFailures}).Info("pool recovery backoff cleared after successful connection")
				}
			}
		})
	}
	recordFailure = func() {
		outcome.Do(func() {
			if collector != nil {
				collector.RecordDialFailure()
			}
			if gate != nil {
				gate.recordFailure(time.Now(), manager)
			}
			if logger != nil {
				fields := logrus.Fields{"event": "pool_dial_failed", "transport": transport}
				if gate != nil {
					snapshot := gate.diagnostics(time.Now())
					fields["consecutive_failures"] = snapshot.ConsecutiveFailures
					fields["backoff_ms"] = snapshot.BackoffMS
					fields["next_attempt_in_ms"] = snapshot.NextAttemptInMS
				}
				logger.WithFields(fields).Warn("tunnel pool dial failed")
			}
		})
	}
	return markSuccess, recordFailure
}

// recordDialFailureIfActive ignores pool dial failures caused by normal
// transport cancellation so shutdown does not extend the next lifecycle's
// recovery backoff.
func recordDialFailureIfActive(ctx context.Context, recordFailure func()) {
	if recordFailure == nil || (ctx != nil && ctx.Err() != nil) {
		return
	}
	recordFailure()
}

// adaptiveDialTimeout uses a fresh measured RTT to extend slow-path
// connection establishment, but never beyond four times the configured
// timeout. A missing or stale RTT leaves the operator's timeout unchanged.
func adaptiveDialTimeout(base time.Duration, manager *runtimecfg.Manager) time.Duration {
	if base <= 0 || manager == nil {
		return base
	}
	sample := manager.Telemetry().Snapshot(time.Now())
	if !sample.RTTValid || sample.RTT <= 0 {
		return base
	}
	target := sample.RTT*3 + sample.RTTVariation*2
	maximum := base * 4
	if target > maximum {
		target = maximum
	}
	if target < base {
		return base
	}
	return target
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

const retryJitterPercent = 20

// jitterRetryInterval spreads concurrent reconnects around the configured
// retry interval without changing its adaptive base value.
func jitterRetryInterval(interval time.Duration) time.Duration {
	if interval <= 0 {
		return interval
	}
	spread := interval * retryJitterPercent / 100
	if spread <= 0 {
		return interval
	}
	offset := time.Duration(rand.Int64N(int64(spread)*2+1)) - spread
	return interval + offset
}

func waitRetryInterval(ctx context.Context, manager *runtimecfg.Manager, fallback time.Duration) bool {
	if ctx == nil {
		return false
	}

	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	baseInterval := fallback
	var updates <-chan runtimecfg.Snapshot
	if manager != nil {
		updates = manager.Subscribe(waitCtx)
		if current := manager.Snapshot().Values.RetryInterval; current > 0 {
			baseInterval = current
		}
	}
	if baseInterval <= 0 {
		baseInterval = time.Second
	}

	timer := time.NewTimer(jitterRetryInterval(baseInterval))
	defer timer.Stop()

	resetTimer := func(next time.Duration) {
		if next <= 0 || next == baseInterval {
			return
		}
		baseInterval = next
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(jitterRetryInterval(baseInterval))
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
				if latest > 0 && latest != baseInterval {
					baseInterval = latest
					timer.Reset(jitterRetryInterval(baseInterval))
					continue
				}
			}
			return true
		}
	}
}
