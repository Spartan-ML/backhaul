package runtimecfg

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// Telemetry is one point-in-time view of transport activity. Counter fields
// are cumulative; rates and validity flags describe the latest sampling window.
type Telemetry struct {
	RTT                  time.Duration
	RTTVariation          time.Duration
	RTTValid              bool
	RTTProbeAttempts      uint64
	RTTProbeFailures      uint64
	BytesReceived         uint64
	BytesSent             uint64
	ThroughputBPS         uint64
	ReceiveThroughputBPS  uint64
	SendThroughputBPS     uint64
	ThroughputValid       bool
	SampleInterval        time.Duration
	ActiveConnections     int
	ConnectionDemand      float64
	DemandValid            bool
	DialAttempts           uint64
	DialFailures           uint64
}

const (
	minDialSamplesForRate  = 2
	minProbeSamplesForRate = 2

	degradedSamplesToBackoff = 2
	severeSamplesToShrink    = 3
	highLoadSamplesToGrow    = 3
	lowLoadSamplesToShrink   = 6
	healthySamplesToRecover  = 6

	minDemandRequestsPerSec = 0.5
	maxIdleDemandPerSec     = 0.2
)

type counterRates struct {
	dialFailureRate float64
	dialAttempts    uint64
	dialValid       bool

	probeFailureRate float64
	probeAttempts    uint64
	probeValid       bool
}

type Controller struct {
	manager *Manager

	mu sync.Mutex

	lastChange time.Time

	highLoadSamples int
	lowLoadSamples  int
	degradedSamples int
	healthySamples  int

	previousDialAttempts  uint64
	previousDialFailures  uint64
	previousProbeAttempts uint64
	previousProbeFailures uint64
	countersInitialized   bool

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
	if err := validateTelemetry(sample); err != nil {
		return Snapshot{}, false, err
	}
	if now.IsZero() {
		now = time.Now()
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	current := c.manager.Snapshot()
	if !c.policyInitialized || c.lastPolicy != current.Policy {
		c.resetSamples()
		c.lastPolicy = current.Policy
		c.policyInitialized = true
	}

	rates := c.observeCounterRates(sample)
	if !current.Policy.Enabled {
		c.resetSamples()
		return current, false, nil
	}

	target := clampInt(current.Values.PoolTarget, current.Policy.MinPoolTarget, current.Policy.MaxPoolTarget)
	health := evaluateNetworkHealth(current.Policy.Profile, sample, rates)
	if !health.known {
		// Absence of measurements is not evidence of a healthy network. Wait for
		// a valid RTT sample or a sufficiently large counter window.
		c.resetLoadSamples()
		return current, false, nil
	}

	next := current.Values
	changed := false

	if health.degraded {
		c.degradedSamples++
		c.healthySamples = 0
		c.resetLoadSamples()

		if c.degradedSamples >= degradedSamplesToBackoff && c.cooldownElapsed(current.Policy, now) {
			next.RetryInterval = increaseDuration(next.RetryInterval, current.Policy.MaxRetryInterval)
			changed = next != current.Values
		}

		if health.severe && c.degradedSamples >= severeSamplesToShrink && target > current.Policy.MinPoolTarget {
			next.PoolTarget = target - 1
			changed = changed || next != current.Values
		}
	} else {
		c.degradedSamples = 0
		c.healthySamples++

		occupancy := float64(sample.ActiveConnections) / float64(target)
		highThreshold := poolHighWatermark(current.Policy.Profile, sample)
		demandAllowsGrowth := !sample.DemandValid || sample.ConnectionDemand >= minDemandRequestsPerSec
		highPressure := occupancy >= highThreshold && demandAllowsGrowth
		if occupancy >= 0.95 {
			// A nearly saturated pool is a stronger signal than a low arrival
			// rate during a short sampling window.
			highPressure = true
		}
		lowPressure := sample.DemandValid &&
			occupancy <= 0.25 &&
			float64(sample.ConnectionDemand) <= maxIdleDemandPerSec

		if highPressure {
			c.highLoadSamples++
			c.lowLoadSamples = 0
		} else if lowPressure {
			c.lowLoadSamples++
			c.highLoadSamples = 0
		} else {
			c.resetLoadSamples()
		}

		if c.cooldownElapsed(current.Policy, now) {
			switch {
			case c.highLoadSamples >= highLoadSamplesToGrow && target < current.Policy.MaxPoolTarget:
				step := 1
				if current.Policy.Profile == ProfileThroughput {
					step = 2
				}
				next.PoolTarget = minInt(current.Policy.MaxPoolTarget, target+step)
				changed = next != current.Values
			case c.lowLoadSamples >= lowLoadSamplesToShrink && target > current.Policy.MinPoolTarget:
				next.PoolTarget = target - 1
				changed = next != current.Values
			}

			if c.healthySamples >= healthySamplesToRecover {
				next.RetryInterval = decreaseDuration(next.RetryInterval, current.Policy.MinRetryInterval)
				changed = changed || next != current.Values
			}
		}
	}

	if !changed {
		return current, false, nil
	}

	updated, err := c.manager.UpdateValuesAtRevision(current.Revision, next)
	if errors.Is(err, ErrRevisionConflict) {
		c.resetSamples()
		return c.manager.Snapshot(), false, nil
	}
	if err != nil {
		return current, false, err
	}

	c.lastChange = now
	c.resetSamples()
	return updated, true, nil
}

type networkHealth struct {
	known    bool
	degraded bool
	severe   bool
}

func evaluateNetworkHealth(profile Profile, sample Telemetry, rates counterRates) networkHealth {
	rttLimit, variationLimit := rttThresholds(profile)
	health := networkHealth{
		known: sample.RTTValid || rates.dialValid || rates.probeValid,
	}

	if sample.RTTValid && (sample.RTT >= rttLimit || sample.RTTVariation >= variationLimit) {
		health.degraded = true
	}
	if rates.dialValid && rates.dialFailureRate >= 0.25 {
		health.degraded = true
	}
	if rates.probeValid && rates.probeFailureRate >= 0.5 {
		health.degraded = true
	}

	health.severe =
		(rates.dialValid && rates.dialAttempts >= 3 && rates.dialFailureRate >= 0.5) ||
			(rates.probeValid && rates.probeAttempts >= 3 && rates.probeFailureRate >= 0.75)
	return health
}

func rttThresholds(profile Profile) (time.Duration, time.Duration) {
	switch profile {
	case ProfileLatency:
		return 300 * time.Millisecond, 100 * time.Millisecond
	case ProfileThroughput:
		return 750 * time.Millisecond, 300 * time.Millisecond
	default:
		return 500 * time.Millisecond, 200 * time.Millisecond
	}
}

func poolHighWatermark(profile Profile, sample Telemetry) float64 {
	switch profile {
	case ProfileLatency:
		return 0.90
	case ProfileThroughput:
		// Ten MiB/s in either aggregate direction is a high-throughput signal.
		if sample.ThroughputValid && sample.ThroughputBPS >= 80<<20 {
			return 0.60
		}
		return 0.70
	default:
		return 0.80
	}
}

func (c *Controller) observeCounterRates(sample Telemetry) counterRates {
	if !c.countersInitialized {
		c.seedCounters(sample)
		return counterRates{}
	}

	rates := counterRates{}
	if sample.DialAttempts >= c.previousDialAttempts && sample.DialFailures >= c.previousDialFailures {
		rates.dialAttempts = sample.DialAttempts - c.previousDialAttempts
		dialFailures := sample.DialFailures - c.previousDialFailures
		if rates.dialAttempts >= minDialSamplesForRate {
			if dialFailures > rates.dialAttempts {
				dialFailures = rates.dialAttempts
			}
			rates.dialFailureRate = float64(dialFailures) / float64(rates.dialAttempts)
			rates.dialValid = true
		}
	}

	if sample.RTTProbeAttempts >= c.previousProbeAttempts && sample.RTTProbeFailures >= c.previousProbeFailures {
		rates.probeAttempts = sample.RTTProbeAttempts - c.previousProbeAttempts
		probeFailures := sample.RTTProbeFailures - c.previousProbeFailures
		if rates.probeAttempts >= minProbeSamplesForRate {
			if probeFailures > rates.probeAttempts {
				probeFailures = rates.probeAttempts
			}
			rates.probeFailureRate = float64(probeFailures) / float64(rates.probeAttempts)
			rates.probeValid = true
		}
	}

	// Counters may restart with the transport manager. A decrease invalidates
	// this window and establishes a fresh baseline instead of treating the new
	// cumulative total as failures in one sample.
	c.previousDialAttempts = sample.DialAttempts
	c.previousDialFailures = sample.DialFailures
	c.previousProbeAttempts = sample.RTTProbeAttempts
	c.previousProbeFailures = sample.RTTProbeFailures
	return rates
}

func (c *Controller) seedCounters(sample Telemetry) {
	c.previousDialAttempts = sample.DialAttempts
	c.previousDialFailures = sample.DialFailures
	c.previousProbeAttempts = sample.RTTProbeAttempts
	c.previousProbeFailures = sample.RTTProbeFailures
	c.countersInitialized = true
}

func validateTelemetry(sample Telemetry) error {
	if sample.ActiveConnections < 0 ||
		sample.ConnectionDemand < 0 || math.IsNaN(sample.ConnectionDemand) || math.IsInf(sample.ConnectionDemand, 0) ||
		sample.RTT < 0 ||
		sample.RTTVariation < 0 ||
		sample.SampleInterval < 0 ||
		sample.DialFailures > sample.DialAttempts ||
		sample.RTTProbeFailures > sample.RTTProbeAttempts {
		return fmt.Errorf("invalid transport telemetry")
	}
	if sample.ThroughputValid && sample.SampleInterval <= 0 {
		return fmt.Errorf("valid throughput telemetry requires a positive sample interval")
	}
	return nil
}

func (c *Controller) resetSamples() {
	c.resetLoadSamples()
	c.degradedSamples = 0
	c.healthySamples = 0
}

func (c *Controller) resetLoadSamples() {
	c.highLoadSamples = 0
	c.lowLoadSamples = 0
}

func (c *Controller) cooldownElapsed(policy Policy, now time.Time) bool {
	return c.lastChange.IsZero() || (now.After(c.lastChange) && now.Sub(c.lastChange) >= policy.Cooldown) || now.Equal(c.lastChange)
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

func clampInt(value, minimum, maximum int) int {
	if value < minimum {
		return minimum
	}
	if value > maximum {
		return maximum
	}
	return value
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
