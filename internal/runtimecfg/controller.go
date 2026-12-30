package runtimecfg

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

type Telemetry struct {
	RTT               time.Duration
	RTTVariation      time.Duration
	RTTValid          bool
	RTTProbeAttempts  uint64
	RTTProbeFailures  uint64
	BytesReceived     uint64
	BytesSent         uint64
	ThroughputBPS         uint64
	ReceiveThroughputBPS uint64
	SendThroughputBPS    uint64
	ThroughputValid   bool
	SampleInterval    time.Duration
	ActiveConnections int
	ConnectionDemand  int
	DemandValid       bool
	DialAttempts      uint64
	DialFailures      uint64
}

type Controller struct {
	manager *Manager

	mu               sync.Mutex
	lastChange       time.Time
	highLoadSamples  int
	lowLoadSamples   int
	unstableSamples  int
	stableSamples    int
	previousAttempts  uint64
	previousFailures  uint64
	lastPolicy        Policy
	policyInitialized bool
}

func NewController(manager *Manager) *Controller {
	return &Controller{manager: manager}
}

func (c *Controller) Observe(sample Telemetry) (Snapshot, bool, error) {
	return c.ObserveAt(sample, time.Now())
}

func (c *Controller) ObserveAt(sample Telemetry, now time.Time) (Snapshot, bool, error) {
	if c == nil || c.manager == nil {
		return Snapshot{}, false, fmt.Errorf("adaptive controller requires a runtime settings manager")
	}
	if sample.ActiveConnections < 0 || sample.ConnectionDemand < 0 || sample.RTT < 0 || sample.RTTVariation < 0 || sample.SampleInterval < 0 || sample.DialFailures > sample.DialAttempts || sample.RTTProbeFailures > sample.RTTProbeAttempts {
		return Snapshot{}, false, fmt.Errorf("invalid transport telemetry")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	current := c.manager.Snapshot()
	if !c.policyInitialized || c.lastPolicy != current.Policy {
		if c.policyInitialized {
			c.resetSamples()
			c.previousAttempts = sample.DialAttempts
			c.previousFailures = sample.DialFailures
		}
		c.lastPolicy = current.Policy
		c.policyInitialized = true
	}
	if !current.Policy.Enabled {
		c.resetSamples()
		c.previousAttempts = sample.DialAttempts
		c.previousFailures = sample.DialFailures
		return current, false, nil
	}

	failureRate := c.failureRate(sample)
	target := current.Values.PoolTarget
	if target < current.Policy.MinPoolTarget {
		target = current.Policy.MinPoolTarget
	}
	if target > current.Policy.MaxPoolTarget {
		target = current.Policy.MaxPoolTarget
	}

	rttAvailable := sample.RTTValid || sample.RTT > 0
	unstable := failureRate >= 0.25 || (rttAvailable && (sample.RTT >= 500*time.Millisecond || sample.RTTVariation >= 200*time.Millisecond))
	if unstable {
		c.unstableSamples++
		c.stableSamples = 0
		c.highLoadSamples = 0
		c.lowLoadSamples = 0
	} else {
		c.unstableSamples = 0
		c.stableSamples++
	}

	next := current.Values
	changed := false

	if unstable && c.unstableSamples >= 2 && c.cooldownElapsed(current.Policy, now) {
		next.RetryInterval = increaseDuration(next.RetryInterval, current.Policy.MaxRetryInterval)
		if failureRate >= 0.5 && target > current.Policy.MinPoolTarget {
			target--
		}
		next.PoolTarget = target
		changed = next != current.Values
	} else if !unstable {
		poolDemand := sample.ActiveConnections
		if sample.DemandValid {
			poolDemand = sample.ConnectionDemand
		}
		utilization := float64(poolDemand) / float64(target)
		highThreshold := 0.80
		if current.Policy.Profile == ProfileLatency {
			highThreshold = 0.90
		} else if current.Policy.Profile == ProfileThroughput {
			highThreshold = 0.70
			// The profile threshold is 10 MiB/s expressed in bits per second.
			if (sample.ThroughputValid || sample.ThroughputBPS > 0) && sample.ThroughputBPS >= 80<<20 {
				highThreshold = 0.60
			}
		}
		if utilization >= highThreshold {
			c.highLoadSamples++
			c.lowLoadSamples = 0
		} else if utilization <= 0.25 {
			c.lowLoadSamples++
			c.highLoadSamples = 0
		} else {
			c.highLoadSamples = 0
			c.lowLoadSamples = 0
		}

		if c.highLoadSamples >= 3 && c.cooldownElapsed(current.Policy, now) {
			step := 1
			if current.Policy.Profile == ProfileThroughput {
				step = 2
			}
			next.PoolTarget = minInt(current.Policy.MaxPoolTarget, target+step)
			changed = next != current.Values
		} else if c.lowLoadSamples >= 5 && c.cooldownElapsed(current.Policy, now) {
			next.PoolTarget = maxInt(current.Policy.MinPoolTarget, target-1)
			changed = next != current.Values
		}

		if c.stableSamples >= 5 && c.cooldownElapsed(current.Policy, now) {
			next.RetryInterval = decreaseDuration(next.RetryInterval, current.Policy.MinRetryInterval)
			changed = changed || next != current.Values
		}
	}

	if !changed {
		return current, false, nil
	}
	updated, err := c.manager.UpdateValuesAtRevision(current.Revision, next)
	if errors.Is(err, ErrRevisionConflict) {
		return c.manager.Snapshot(), false, nil
	}
	if err != nil {
		return current, false, err
	}
	c.lastChange = now
	c.highLoadSamples = 0
	c.lowLoadSamples = 0
	c.unstableSamples = 0
	c.stableSamples = 0
	return updated, true, nil
}

func (c *Controller) resetSamples() {
	c.highLoadSamples = 0
	c.lowLoadSamples = 0
	c.unstableSamples = 0
	c.stableSamples = 0
}

func (c *Controller) failureRate(sample Telemetry) float64 {
	attempts := sample.DialAttempts
	failures := sample.DialFailures
	attemptDelta := attempts
	failureDelta := failures
	if attempts >= c.previousAttempts && failures >= c.previousFailures {
		attemptDelta = attempts - c.previousAttempts
		failureDelta = failures - c.previousFailures
	}
	c.previousAttempts = attempts
	c.previousFailures = failures
	if attemptDelta == 0 {
		return 0
	}
	if failureDelta > attemptDelta {
		failureDelta = attemptDelta
	}
	return float64(failureDelta) / float64(attemptDelta)
}

func (c *Controller) cooldownElapsed(policy Policy, now time.Time) bool {
	return c.lastChange.IsZero() || policy.Cooldown == 0 || now.Sub(c.lastChange) >= policy.Cooldown
}

func increaseDuration(value, maximum time.Duration) time.Duration {
	next := value + value/4
	if next <= value {
		next = value + time.Millisecond
	}
	if next > maximum {
		return maximum
	}
	return next
}

func decreaseDuration(value, minimum time.Duration) time.Duration {
	next := value - value/10
	if next >= value {
		next = value - time.Millisecond
	}
	if next < minimum {
		return minimum
	}
	return next
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
