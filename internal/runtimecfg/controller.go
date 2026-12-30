package runtimecfg

import (
	"context"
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
	ActiveStreams         int
	Multiplexed           bool
	PeerMuxCapacity        int
	HostCPUPercent        float64
	HostCPUValid          bool
	HostMemoryUsedPercent float64
	HostMemoryValid       bool
	TCPRetransmitRate     float64
	TCPRetransmitValid    bool
	TCPOutSegments        uint64
	InterfaceDropRate     float64
	InterfaceDropValid    bool
	InterfacePackets      uint64
	PeerHostMetrics       HostMetrics
	PeerHostMetricsValid  bool
	ConnectionDemand      float64
	DemandValid            bool
	DialAttempts           uint64
	DialFailures           uint64
}

const (
	minDialSamplesForRate  = 2
	minProbeSamplesForRate = 2
	counterWindowSize      = 6

	degradedSamplesToBackoff = 2
	severeSamplesToShrink    = 3
	highLoadSamplesToGrow    = 3
	lowLoadSamplesToShrink   = 6
	healthySamplesToRecover  = 6

	minDemandRequestsPerSec = 0.5
	maxIdleDemandPerSec     = 0.2

	minHostNetworkSamples          = 20
	tcpRetransmitDegradedRate       = 0.03
	tcpRetransmitSevereRate         = 0.10
	interfaceDropDegradedRate       = 0.01
	interfaceDropSevereRate         = 0.05
	hostCPUHighWatermark             = 85.0
	hostMemoryHighWatermark          = 90.0
)

type counterRates struct {
	dialFailureRate float64
	dialAttempts    uint64
	dialValid       bool

	probeFailureRate float64
	probeAttempts    uint64
	probeValid       bool
}

type counterDelta struct {
	attempts uint64
	failures uint64
}

type counterWindow struct {
	samples [counterWindowSize]counterDelta
	next    int
	count   int
}

func (w *counterWindow) add(delta counterDelta) {
	w.samples[w.next] = delta
	w.next = (w.next + 1) % len(w.samples)
	if w.count < len(w.samples) {
		w.count++
	}
}

func (w *counterWindow) reset() {
	*w = counterWindow{}
}

func (w *counterWindow) rate(minimumAttempts uint64) (float64, uint64, bool) {
	var attempts, failures uint64
	for i := 0; i < w.count; i++ {
		attempts += w.samples[i].attempts
		failures += w.samples[i].failures
	}
	if attempts < minimumAttempts {
		return 0, attempts, false
	}
	if failures > attempts {
		failures = attempts
	}
	return float64(failures) / float64(attempts), attempts, true
}

type Controller struct {
	manager *Manager

	mu sync.Mutex

	lastChange time.Time

	highLoadSamples int
	lowLoadSamples  int
	degradedSamples int
	healthySamples  int

	receiveBufferGrowSamples   int
	receiveBufferShrinkSamples int
	sendBufferGrowSamples      int
	sendBufferShrinkSamples    int

	keepAliveGrowSamples  int
	keepAliveShrinkSamples int
	heartbeatGrowSamples int
	heartbeatShrinkSamples int

	peerUpdatePending bool
	peerUpdateErr     error

	previousDialAttempts  uint64
	previousDialFailures  uint64
	previousProbeAttempts uint64
	previousProbeFailures uint64
	countersInitialized   bool
	dialWindow            counterWindow
	probeWindow           counterWindow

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

	if c.peerUpdateErr != nil {
		err := c.peerUpdateErr
		c.peerUpdateErr = nil
		return c.manager.Snapshot(), false, fmt.Errorf("adaptive peer runtime update failed: %w", err)
	}

	current := c.manager.Snapshot()
	if !c.policyInitialized || c.lastPolicy != current.Policy {
		c.resetSamples()
		c.dialWindow.reset()
		c.probeWindow.reset()
		c.seedCounters(sample)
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
		c.resetSamples()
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

		// For MUX, shrink only when the authenticated peer capacity is known
		// and the remaining pool still has substantial headroom. A severe network
		// signal alone must not remove capacity from a busy multiplexed pool.
		severeShrinkSafe := !sample.Multiplexed
		if sample.Multiplexed && sample.PeerMuxCapacity > 0 && target > current.Policy.MinPoolTarget && sample.DemandValid && sample.ConnectionDemand <= maxIdleDemandPerSec {
			remainingCapacity := float64(target-1) * float64(sample.PeerMuxCapacity)
			severeShrinkSafe = remainingCapacity > 0 && float64(sample.ActiveStreams)/remainingCapacity <= 0.25
		}
		if health.severe && severeShrinkSafe && c.degradedSamples >= severeSamplesToShrink && c.cooldownElapsed(current.Policy, now) && target > current.Policy.MinPoolTarget {
			next.PoolTarget = target - 1
			changed = changed || next != current.Values
		}
	} else {
		c.degradedSamples = 0
		c.healthySamples++

		// MUX sessions carry multiple streams. Normalize active stream count by
		// the aggregate capacity advertised by the authenticated peer. Without
		// that capability, keep the session pool fixed rather than guessing.
		occupancy := 0.0
		capacityKnown := true
		if sample.Multiplexed {
			if sample.PeerMuxCapacity <= 0 {
				capacityKnown = false
			} else {
				capacity := float64(target) * float64(sample.PeerMuxCapacity)
				occupancy = float64(sample.ActiveStreams) / capacity
			}
		} else {
			occupancy = float64(sample.ActiveConnections) / float64(target)
		}
		if capacityKnown {
			highThreshold := poolHighWatermark(current.Policy.Profile, sample)
			demandAllowsGrowth := !sample.DemandValid || sample.ConnectionDemand >= minDemandRequestsPerSec
			resourcePressure := hostResourcePressure(sample)
			highPressure := !resourcePressure && occupancy >= highThreshold && demandAllowsGrowth
			if occupancy >= 0.95 && !resourcePressure {
				// A nearly saturated pool is a stronger signal than a low arrival
				// rate during a short sampling window, but host saturation still
				// prevents adding more workers.
				highPressure = true
			}
			lowPressure := sample.DemandValid &&
				occupancy <= 0.25 &&
				sample.ConnectionDemand <= maxIdleDemandPerSec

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
			}
		} else {
			c.resetLoadSamples()
		}

		if c.cooldownElapsed(current.Policy, now) && c.healthySamples >= healthySamplesToRecover {
			next.RetryInterval = decreaseDuration(next.RetryInterval, current.Policy.MinRetryInterval)
			changed = changed || next != current.Values
		}
	}

	canAdaptTimers := c.cooldownElapsed(current.Policy, now)
	if c.adaptConnectionTimers(current.Policy, sample, &next, canAdaptTimers, current.BaseValues, current.Values) {
		changed = true
	}
	if c.adaptSocketBuffers(current.Policy, sample, health.degraded, &next, canAdaptTimers, current.Values) {
		changed = true
	}
	if !changed {
		return current, false, nil
	}

	updated, applied, err := c.applyAdaptiveValues(current, next)
	if errors.Is(err, ErrRevisionConflict) {
		c.resetSamples()
		return c.manager.Snapshot(), false, nil
	}
	if err != nil {
		return updated, applied, err
	}
	if applied {
		c.lastChange = now
		c.resetSamples()
	}
	return updated, applied, nil
}

type networkHealth struct {
	known    bool
	degraded bool
	severe   bool
}

func evaluateNetworkHealth(profile Profile, sample Telemetry, rates counterRates) networkHealth {
	rttLimit, variationLimit := rttThresholds(profile)
	tcpRetransmitRate, tcpNetworkValid := maxHostNetworkRate(
		sample.TCPRetransmitRate, sample.TCPRetransmitValid, sample.TCPOutSegments,
		sample.PeerHostMetrics.TCPRetransmitRate, sample.PeerHostMetrics.TCPRetransmitValid, sample.PeerHostMetrics.TCPOutSegments,
		sample.PeerHostMetricsValid,
	)
	interfaceDropRate, interfaceNetworkValid := maxHostNetworkRate(
		sample.InterfaceDropRate, sample.InterfaceDropValid, sample.InterfacePackets,
		sample.PeerHostMetrics.InterfaceDropRate, sample.PeerHostMetrics.InterfaceDropValid, sample.PeerHostMetrics.InterfacePackets,
		sample.PeerHostMetricsValid,
	)
	health := networkHealth{
		known: sample.RTTValid || rates.dialValid || rates.probeValid || tcpNetworkValid || interfaceNetworkValid,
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
	if tcpNetworkValid && tcpRetransmitRate >= tcpRetransmitDegradedRate {
		health.degraded = true
	}
	if interfaceNetworkValid && interfaceDropRate >= interfaceDropDegradedRate {
		health.degraded = true
	}

	health.severe =
		(rates.dialValid && rates.dialAttempts >= 3 && rates.dialFailureRate >= 0.5) ||
			(rates.probeValid && rates.probeAttempts >= 3 && rates.probeFailureRate >= 0.75) ||
			(tcpNetworkValid && tcpRetransmitRate >= tcpRetransmitSevereRate) ||
			(interfaceNetworkValid && interfaceDropRate >= interfaceDropSevereRate)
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

func hostResourcePressure(sample Telemetry) bool {
	localPressure := (sample.HostCPUValid && sample.HostCPUPercent >= hostCPUHighWatermark) ||
		(sample.HostMemoryValid && sample.HostMemoryUsedPercent >= hostMemoryHighWatermark)
	if localPressure {
		return true
	}
	return sample.PeerHostMetricsValid &&
		((sample.PeerHostMetrics.HostCPUValid && sample.PeerHostMetrics.HostCPUPercent >= hostCPUHighWatermark) ||
			(sample.PeerHostMetrics.HostMemoryValid && sample.PeerHostMetrics.HostMemoryUsedPercent >= hostMemoryHighWatermark))
}

// MaxRecoveryHostNetworkRate exposes the controller's validated local/peer
// network-rate selection to transport recovery. Peer freshness is supplied by
// the telemetry snapshot, which validates receipt-time TTL.
func MaxRecoveryHostNetworkRate(localRate float64, localValid bool, localSamples uint64, peerRate float64, peerValid bool, peerSamples uint64, peerFresh bool) (float64, bool) {
	return maxHostNetworkRate(localRate, localValid, localSamples, peerRate, peerValid, peerSamples, peerFresh)
}

func maxHostNetworkRate(localRate float64, localValid bool, localSamples uint64, peerRate float64, peerValid bool, peerSamples uint64, peerFresh bool) (float64, bool) {
	valid := localValid && localSamples >= minHostNetworkSamples
	rate := 0.0
	if valid {
		rate = localRate
	}
	if peerFresh && peerValid && peerSamples >= minHostNetworkSamples && (!valid || peerRate > rate) {
		rate = peerRate
		valid = true
	}
	return rate, valid
}

func poolHighWatermark(profile Profile, sample Telemetry) float64 {
	switch profile {
	case ProfileLatency:
		return 0.90
	case ProfileThroughput:
		// An aggregate throughput of ten MiB/s is a high-throughput signal.
		if sample.ThroughputValid && sample.ThroughputBPS >= 80<<20 {
			return 0.60
		}
		return 0.70
	default:
		return 0.80
	}
}

const (
	timerGrowthSamplesToApply = 3
	timerReductionSamplesToApply = 8
)

// adaptConnectionTimers only lengthens timers in response to elevated RTT and
// variation, then cautiously returns them toward their immutable startup
// baselines after sustained healthy observations. It never shortens below the
// configured startup values, and invalid RTT samples cannot change timers.
func (c *Controller) adaptConnectionTimers(policy Policy, sample Telemetry, next *Values, canApply bool, baseline, current Values) bool {
	if !sample.RTTValid || sample.RTT <= 0 {
		c.resetTimerSamples()
		return false
	}
	keepAliveTarget := current.KeepAlive
	heartbeatTarget := current.Heartbeat
	rttBudget := sample.RTT*3 + sample.RTTVariation*2
	if rttBudget > keepAliveTarget {
		keepAliveTarget = rttBudget
	}
	heartbeatBudget := sample.RTT*4 + sample.RTTVariation*2
	if heartbeatBudget > heartbeatTarget {
		heartbeatTarget = heartbeatBudget
	}
	keepAliveTarget = clampDuration(keepAliveTarget, baseline.KeepAlive, policy.MinKeepAlive, policy.MaxKeepAlive)
	heartbeatTarget = clampDuration(heartbeatTarget, baseline.Heartbeat, policy.MinHeartbeat, policy.MaxHeartbeat)

	changed := false
	next.KeepAlive, changed = adaptTimerValue(current.KeepAlive, keepAliveTarget, baseline.KeepAlive, canApply, &c.keepAliveGrowSamples, &c.keepAliveShrinkSamples)
	if next.KeepAlive != current.KeepAlive {
		changed = true
	}
	next.Heartbeat, _ = adaptTimerValue(current.Heartbeat, heartbeatTarget, baseline.Heartbeat, canApply, &c.heartbeatGrowSamples, &c.heartbeatShrinkSamples)
	if next.Heartbeat != current.Heartbeat {
		changed = true
	}
	return changed
}

func clampDuration(value, baseline, minimum, maximum time.Duration) time.Duration {
	if value < baseline {
		value = baseline
	}
	if value < minimum {
		value = minimum
	}
	if value > maximum {
		value = maximum
	}
	return value
}

func adaptTimerValue(current, target, baseline time.Duration, canApply bool, growSamples, shrinkSamples *int) (time.Duration, bool) {
	if target > current+current/4 {
		*shrinkSamples = 0
		if !canApply {
			*growSamples = 0
			return current, false
		}
		(*growSamples)++
		if *growSamples < timerGrowthSamplesToApply {
			return current, false
		}
		step := current + maxDuration(current/4, time.Second)
		if step > target {
			step = target
		}
		*growSamples = 0
		return step, step != current
	}
	if current > baseline && target < current-current/100 {
		*growSamples = 0
		if !canApply {
			*shrinkSamples = 0
			return current, false
		}
		(*shrinkSamples)++
		if *shrinkSamples < timerReductionSamplesToApply {
			return current, false
		}
		step := current - maxDuration(current/10, time.Second)
		if step < target {
			step = target
		}
		if step < baseline {
			step = baseline
		}
		*shrinkSamples = 0
		return step, step != current
	}
	*growSamples = 0
	*shrinkSamples = 0
	return current, false
}

func maxDuration(left, right time.Duration) time.Duration {
	if left > right {
		return left
	}
	return right
}

func (c *Controller) resetTimerSamples() {
	c.keepAliveGrowSamples, c.keepAliveShrinkSamples = 0, 0
	c.heartbeatGrowSamples, c.heartbeatShrinkSamples = 0, 0
}

const (
	bufferGrowthSamplesToApply    = 3
	bufferReductionSamplesToApply = 6
	minAdaptiveThroughputBPS      = 256 << 10
	defaultSocketBufferEstimate   = 1 << 20
	minSocketBufferStep           = 64 << 10
	socketBufferSampleInterval    = 5 * time.Second
)

// adaptSocketBuffers estimates a conservative target from twice the directional
// bandwidth-delay product. It requires a fresh RTT and a meaningful throughput
// window. Network degradation suppresses all changes; host pressure suppresses
// growth but still permits reductions after a sustained lower target.
func (c *Controller) adaptSocketBuffers(policy Policy, sample Telemetry, degraded bool, next *Values, canApply bool, current Values) bool {
	target, valid := adaptiveSocketBufferTarget(policy, sample)
	if !valid || degraded {
		c.resetBufferSamples()
		return false
	}
	canGrow := canApply && !hostResourcePressure(sample)
	canShrink := canApply

	receive, receiveChanged := adaptSocketBufferValue(
		current.SocketReceiveBuffer, target, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
		&c.receiveBufferGrowSamples, &c.receiveBufferShrinkSamples, canGrow, canShrink,
	)
	send, sendChanged := adaptSocketBufferValue(
		current.SocketSendBuffer, target, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
		&c.sendBufferGrowSamples, &c.sendBufferShrinkSamples, canGrow, canShrink,
	)
	if receiveChanged {
		next.SocketReceiveBuffer = receive
	}
	if sendChanged {
		next.SocketSendBuffer = send
	}
	return receiveChanged || sendChanged
}

func adaptiveSocketBufferTarget(policy Policy, sample Telemetry) (int, bool) {
	if !sample.RTTValid || !sample.ThroughputValid ||
		sample.RTT <= 0 || sample.SampleInterval < socketBufferSampleInterval {
		return 0, false
	}
	rate := sample.ReceiveThroughputBPS
	if sample.SendThroughputBPS > rate {
		rate = sample.SendThroughputBPS
	}
	if rate < minAdaptiveThroughputBPS {
		return 0, false
	}

	bdpBytes := float64(rate) * sample.RTT.Seconds() / 8
	targetFloat := bdpBytes * 2
	if math.IsNaN(targetFloat) || math.IsInf(targetFloat, 0) || targetFloat < 0 {
		return 0, false
	}
	if targetFloat < float64(policy.MinSocketBufferSize) {
		targetFloat = float64(policy.MinSocketBufferSize)
	}
	if targetFloat > float64(policy.MaxSocketBufferSize) {
		targetFloat = float64(policy.MaxSocketBufferSize)
	}
	target := int(math.Ceil(targetFloat))
	const alignment = 4096
	if target < policy.MaxSocketBufferSize {
		target = ((target + alignment - 1) / alignment) * alignment
	}
	if target > policy.MaxSocketBufferSize {
		target = policy.MaxSocketBufferSize
	}
	return target, true
}

func adaptSocketBufferValue(current, target, minimum, maximum int, growSamples, shrinkSamples *int, canGrow, canShrink bool) (int, bool) {
	effective := current
	if effective == 0 {
		// Zero delegates sizing to the operating system. Compare against a
		// conservative 1 MiB estimate and never force an OS-managed buffer down.
		effective = defaultSocketBufferEstimate
	}
	growThreshold := effective + effective/4
	shrinkThreshold := effective - effective/4

	switch {
	case target > growThreshold:
		*shrinkSamples = 0
		if !canGrow {
			*growSamples = 0
			return current, false
		}
		*growSamples = *growSamples + 1
		if *growSamples < bufferGrowthSamplesToApply {
			return current, false
		}
		step := effective + maxAdaptiveInt(effective/4, minSocketBufferStep)
		if step > target {
			step = target
		}
		if step > maximum {
			step = maximum
		}
		if step < minimum {
			step = minimum
		}
		*growSamples = 0
		return step, step != current
	case current > 0 && target < shrinkThreshold:
		*growSamples = 0
		if !canShrink {
			*shrinkSamples = 0
			return current, false
		}
		*shrinkSamples = *shrinkSamples + 1
		if *shrinkSamples < bufferReductionSamplesToApply {
			return current, false
		}
		step := effective - maxAdaptiveInt(effective/10, minSocketBufferStep)
		if step < target {
			step = target
		}
		if step < minimum {
			step = minimum
		}
		*shrinkSamples = 0
		return step, step != current
	default:
		*growSamples = 0
		*shrinkSamples = 0
		return current, false
	}
}

func maxAdaptiveInt(left, right int) int {
	if left > right {
		return left
	}
	return right
}

// applyAdaptiveValues commits pool and retry changes locally, while shared
// socket-buffer values are sent through the authenticated peer transaction.
func (c *Controller) applyAdaptiveValues(current Snapshot, next Values) (Snapshot, bool, error) {
	localNext := current.Values
	localNext.PoolTarget = next.PoolTarget
	localNext.RetryInterval = next.RetryInterval

	updated := current
	localChanged := localNext != current.Values
	if localChanged {
		var err error
		updated, err = c.manager.UpdateValuesAtRevision(current.Revision, localNext)
		if err != nil {
			return c.manager.Snapshot(), false, err
		}
	}

	if samePeerValues(current.Values, next) || c.peerUpdatePending {
		return updated, localChanged, nil
	}
	coordinator := c.manager.PeerCoordinator()
	if coordinator == nil || !coordinator.Connected() {
		// Local adaptation remains useful while the authenticated peer is
		// unavailable. Shared values are reconsidered on later observations.
		return updated, localChanged, nil
	}

	latest := c.manager.Snapshot()
	if !samePeerValues(latest.Values, current.Values) {
		return latest, localChanged, nil
	}
	peerNext := latest.Values
	peerNext.KeepAlive = next.KeepAlive
	peerNext.Heartbeat = next.Heartbeat
	peerNext.SocketReceiveBuffer = next.SocketReceiveBuffer
	peerNext.SocketSendBuffer = next.SocketSendBuffer
	peerNext.MSS = next.MSS
	if err := c.manager.ValidateValues(peerNext); err != nil {
		return latest, localChanged, err
	}

	c.peerUpdatePending = true
	go c.applyPeerValuesAsync(peerNext)
	return updated, localChanged, nil
}

func (c *Controller) applyPeerValuesAsync(values Values) {
	ctx, cancel := context.WithTimeout(context.Background(), PeerOperationTimeout*6)
	err := c.manager.ApplyPeerValues(ctx, values)
	cancel()

	c.mu.Lock()
	c.peerUpdatePending = false
	if err != nil {
		c.peerUpdateErr = err
	}
	c.lastChange = time.Now()
	c.resetSamples()
	c.mu.Unlock()
}

func (c *Controller) resetBufferSamples() {
	c.resetTimerSamples()
	c.receiveBufferGrowSamples = 0
	c.receiveBufferShrinkSamples = 0
	c.sendBufferGrowSamples = 0
	c.sendBufferShrinkSamples = 0
}

func (c *Controller) observeCounterRates(sample Telemetry) counterRates {
	if !c.countersInitialized {
		c.seedCounters(sample)
		return counterRates{}
	}

	if sample.DialAttempts < c.previousDialAttempts || sample.DialFailures < c.previousDialFailures {
		c.dialWindow.reset()
	} else {
		c.dialWindow.add(counterDelta{
			attempts: sample.DialAttempts - c.previousDialAttempts,
			failures: sample.DialFailures - c.previousDialFailures,
		})
	}

	if sample.RTTProbeAttempts < c.previousProbeAttempts || sample.RTTProbeFailures < c.previousProbeFailures {
		c.probeWindow.reset()
	} else {
		c.probeWindow.add(counterDelta{
			attempts: sample.RTTProbeAttempts - c.previousProbeAttempts,
			failures: sample.RTTProbeFailures - c.previousProbeFailures,
		})
	}

	// Keep six consecutive sampling windows. This allows a low-volume link that
	// produces fewer than two attempts per 10-second tick to still contribute a
	// valid failure rate, while old failures naturally age out after one minute.
	c.previousDialAttempts = sample.DialAttempts
	c.previousDialFailures = sample.DialFailures
	c.previousProbeAttempts = sample.RTTProbeAttempts
	c.previousProbeFailures = sample.RTTProbeFailures

	rates := counterRates{}
	rates.dialFailureRate, rates.dialAttempts, rates.dialValid = c.dialWindow.rate(minDialSamplesForRate)
	rates.probeFailureRate, rates.probeAttempts, rates.probeValid = c.probeWindow.rate(minProbeSamplesForRate)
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
	if sample.ActiveConnections < 0 || sample.ActiveStreams < 0 || sample.PeerMuxCapacity < 0 || sample.PeerMuxCapacity > MaxPeerMuxCapacity ||
		sample.ConnectionDemand < 0 || math.IsNaN(sample.ConnectionDemand) || math.IsInf(sample.ConnectionDemand, 0) ||
		sample.RTT < 0 ||
		sample.RTTVariation < 0 ||
		sample.SampleInterval < 0 ||
		sample.DialFailures > sample.DialAttempts ||
		sample.RTTProbeFailures > sample.RTTProbeAttempts ||
		(sample.HostCPUValid && (!finitePercent(sample.HostCPUPercent))) ||
		(sample.HostMemoryValid && (!finitePercent(sample.HostMemoryUsedPercent))) ||
		(sample.TCPRetransmitValid && (!finiteNonNegative(sample.TCPRetransmitRate))) ||
		(sample.InterfaceDropValid && (!finiteNonNegative(sample.InterfaceDropRate))) {
		return fmt.Errorf("invalid transport telemetry")
	}
	if sample.PeerHostMetricsValid {
		if err := validateHostMetrics(sample.PeerHostMetrics); err != nil {
			return fmt.Errorf("invalid peer host telemetry: %w", err)
		}
	} else if sample.PeerHostMetrics != (HostMetrics{}) {
		return fmt.Errorf("peer host telemetry must be fresh before it can be observed")
	}
	if sample.ThroughputValid && sample.SampleInterval <= 0 {
		return fmt.Errorf("valid throughput telemetry requires a positive sample interval")
	}
	return nil
}

func finitePercent(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0 && value <= 100
}

func finiteNonNegative(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0
}

func (c *Controller) resetSamples() {
	c.resetLoadSamples()
	c.resetBufferSamples()
	c.degradedSamples = 0
	c.healthySamples = 0
}

func (c *Controller) resetLoadSamples() {
	c.highLoadSamples = 0
	c.lowLoadSamples = 0
}

func (c *Controller) cooldownElapsed(policy Policy, now time.Time) bool {
	if c.lastChange.IsZero() {
		return true
	}
	if now.Before(c.lastChange) {
		return false
	}
	return now.Sub(c.lastChange) >= policy.Cooldown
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
