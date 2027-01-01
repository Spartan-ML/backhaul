package transport

import (
	"sync"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
)

const (
	initialRecoveryBackoff = time.Second
	maxRecoveryBackoff     = 30 * time.Second
	congestedRecoveryCap   = 60 * time.Second
)

// recoveryGate rate-limits replacement workers after failed pool dials. Its
// zero value is ready for immediate startup and is safe for concurrent workers.
type recoveryGate struct {
	mu          sync.Mutex
	backoff     time.Duration
	nextAttempt time.Time
	failures    uint32
}

func (g *recoveryGate) recordFailure(now time.Time, manager *runtimecfg.Manager) {
	if g == nil {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.backoff <= 0 {
		g.backoff = initialRecoveryBackoff
	} else if g.backoff < maxRecoveryBackoff {
		g.backoff *= 2
		if g.backoff > maxRecoveryBackoff {
			g.backoff = maxRecoveryBackoff
		}
	}
	g.failures++
	delay := recoveryDelay(g.backoff, congestedRecoveryCap, manager, now)
	g.nextAttempt = now.Add(delay)
}

func (g *recoveryGate) diagnostics(now time.Time) RecoveryGateDiagnostic {
	if g == nil {
		return RecoveryGateDiagnostic{}
	}
	if now.IsZero() {
		now = time.Now()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	result := RecoveryGateDiagnostic{ConsecutiveFailures: g.failures, BackoffMS: g.backoff.Milliseconds()}
	if !g.nextAttempt.IsZero() && now.Before(g.nextAttempt) {
		result.NextAttemptInMS = g.nextAttempt.Sub(now).Milliseconds()
	}
	return result
}

func (g *recoveryGate) recordSuccess() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.backoff = 0
	g.failures = 0
	g.nextAttempt = time.Time{}
	g.mu.Unlock()
}

// allow admits one replacement attempt after the backoff recorded by the
// previous failure. The pool maintainer is the sole caller, so a successful
// check cannot fan out a burst of recovery workers.
func (g *recoveryGate) allow(now time.Time, _ *runtimecfg.Manager) bool {
	if g == nil {
		return true
	}
	if now.IsZero() {
		now = time.Now()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.nextAttempt.IsZero() || !now.Before(g.nextAttempt)
}

// recoveryNetworkDegraded uses only end-to-end/network-path signals. Host CPU
// and memory pressure are handled by pool-growth suppression, not by extending
// network retry delays. Fresh peer metrics are included without trusting peer
// wall clocks; Telemetry.Snapshot enforces the local receipt-time TTL.
func recoveryNetworkDegraded(manager *runtimecfg.Manager, now time.Time) bool {
	if manager == nil {
		return false
	}
	sample := manager.Telemetry().Snapshot(now)
	policy := manager.Snapshot().Policy
	rttLimit, variationLimit := 500*time.Millisecond, 200*time.Millisecond
	switch policy.Profile {
	case runtimecfg.ProfileLatency:
		rttLimit, variationLimit = 300*time.Millisecond, 100*time.Millisecond
	case runtimecfg.ProfileThroughput:
		rttLimit, variationLimit = 750*time.Millisecond, 300*time.Millisecond
	}
	if sample.RTTValid && (sample.RTT >= rttLimit || sample.RTTVariation >= variationLimit) {
		return true
	}
	tcpRate, tcpValid := runtimecfg.MaxRecoveryHostNetworkRate(
		sample.TCPRetransmitRate, sample.TCPRetransmitValid, sample.TCPOutSegments,
		sample.PeerHostMetrics.TCPRetransmitRate, sample.PeerHostMetrics.TCPRetransmitValid, sample.PeerHostMetrics.TCPOutSegments,
		sample.PeerHostMetricsValid,
	)
	if tcpValid && tcpRate >= 0.03 {
		return true
	}
	dropRate, dropValid := runtimecfg.MaxRecoveryHostNetworkRate(
		sample.InterfaceDropRate, sample.InterfaceDropValid, sample.InterfacePackets,
		sample.PeerHostMetrics.InterfaceDropRate, sample.PeerHostMetrics.InterfaceDropValid, sample.PeerHostMetrics.InterfacePackets,
		sample.PeerHostMetricsValid,
	)
	return dropValid && dropRate >= 0.01
}

// recoveryDelay applies the same conservative congestion multiplier to endpoint
// cooldowns and pool replacement backoff. Resource pressure alone never changes
// network retry timing.
func recoveryDelay(base, maximum time.Duration, manager *runtimecfg.Manager, now time.Time) time.Duration {
	if base <= 0 {
		return 0
	}
	if maximum <= 0 {
		maximum = base
	}
	delay := base
	if recoveryNetworkDegraded(manager, now) {
		if delay > maximum/2 {
			delay = maximum
		} else {
			delay *= 2
		}
	}
	if delay > maximum {
		delay = maximum
	}
	return delay
}
