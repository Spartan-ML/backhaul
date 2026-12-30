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
	delay := g.backoff
	if recoveryNetworkDegraded(manager, now) {
		delay *= 2
		if delay > congestedRecoveryCap {
			delay = congestedRecoveryCap
		}
	}
	g.nextAttempt = now.Add(delay)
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

func recoveryNetworkDegraded(manager *runtimecfg.Manager, now time.Time) bool {
	if manager == nil {
		return false
	}
	sample := manager.Telemetry().Snapshot(now)
	if sample.RTTValid && (sample.RTT >= 250*time.Millisecond || sample.RTTVariation >= 100*time.Millisecond) {
		return true
	}
	if sample.TCPRetransmitValid && sample.TCPRetransmitRate >= 0.03 {
		return true
	}
	if sample.InterfaceDropValid && sample.InterfaceDropRate >= 0.01 {
		return true
	}
	if sample.HostCPUValid && sample.HostCPUPercent >= 85 {
		return true
	}
	if sample.HostMemoryValid && sample.HostMemoryUsedPercent >= 90 {
		return true
	}
	return false
}
