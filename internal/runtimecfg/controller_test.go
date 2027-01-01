package runtimecfg

import (
	"math"
	"testing"
	"time"
)

func controllerManager(t *testing.T, profile Profile, maxPool int, cooldown time.Duration) *Manager {
	t.Helper()
	policy := testPolicy()
	policy.Profile = profile
	policy.MaxPoolTarget = maxPool
	policy.Cooldown = cooldown
	manager, err := NewManager(policy, testValues())
	if err != nil {
		t.Fatal(err)
	}
	return manager
}

func healthyTelemetry(active int, demand float64) Telemetry {
	return Telemetry{
		RTT:               80 * time.Millisecond,
		RTTValid:          true,
		ActiveConnections: active,
		ConnectionDemand:  demand,
		DemandValid:       true,
	}
}

func TestControllerIncreasesPoolAfterSustainedHealthyHighPressure(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(4, 1.0)
	now := time.Unix(100, 0)

	for i := 0; i < highLoadSamplesToGrow-1; i++ {
		if _, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second)); err != nil || changed {
			t.Fatalf("sample %d changed settings unexpectedly: changed=%v err=%v", i, changed, err)
		}
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(20*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.PoolTarget != 5 {
		t.Fatalf("high pressure update = %#v, changed=%v; want pool target 5", updated, changed)
	}
}

func TestControllerDoesNotGrowWhenNetworkHealthIsUnknown(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := Telemetry{
		ActiveConnections: 4,
		ConnectionDemand:  4,
		DemandValid:       true,
	}
	now := time.Unix(150, 0)

	for i := 0; i < 8; i++ {
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed || updated.Values.PoolTarget != testValues().PoolTarget {
			t.Fatalf("controller adapted without valid health measurements: %#v", updated)
		}
	}
}

func TestControllerUsesDirectionalThroughputThresholdAndPoolMaximum(t *testing.T) {
	policy := testPolicy()
	policy.Profile = ProfileThroughput
	policy.MaxPoolTarget = 12
	policy.MinRetryInterval = testValues().RetryInterval
	values := testValues()
	values.PoolTarget = 10
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	now := time.Unix(200, 0)

	sample := healthyTelemetry(6, 1.0)
	sample.ThroughputValid = true
	sample.SampleInterval = 10 * time.Second
	sample.ReceiveThroughputBPS = 15 << 20
	sample.SendThroughputBPS = 5 << 20
	sample.ThroughputBPS = sample.ReceiveThroughputBPS + sample.SendThroughputBPS

	for i := 0; i < 3; i++ {
		if _, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second)); err != nil || changed {
			t.Fatalf("20 Mbps sample %d changed settings unexpectedly: changed=%v err=%v", i, changed, err)
		}
	}
	if got := manager.Snapshot().Values.PoolTarget; got != 10 {
		t.Fatalf("pool target at 20 Mbps = %d, want unchanged target 10", got)
	}

	// 10 MiB/s aggregate is 80 Mib/s; it lowers the throughput profile
	// occupancy threshold from 70% to 60%.
	sample.ReceiveThroughputBPS = 64 << 20
	sample.SendThroughputBPS = 16 << 20
	sample.ThroughputBPS = 80 << 20
	for i := 0; i < 3; i++ {
		if _, _, err := controller.ObserveAt(sample, now.Add(time.Duration(i+3)*10*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if got := manager.Snapshot().Values.PoolTarget; got != 12 {
		t.Fatalf("pool target at 10 MiB/s = %d, want increased target 12", got)
	}
}

func TestControllerBacksOffRetryAfterRepeatedDialFailures(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	now := time.Unix(300, 0)

	baseline := healthyTelemetry(2, 0.5)
	if _, changed, err := controller.ObserveAt(baseline, now); err != nil || changed {
		t.Fatalf("baseline sample changed settings: changed=%v err=%v", changed, err)
	}

	for i := uint64(1); i <= 2; i++ {
		sample := healthyTelemetry(2, 0.5)
		sample.DialAttempts = i * 4
		sample.DialFailures = i // 25% failures over each window
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 && changed {
			t.Fatal("one degraded window should not trigger backoff")
		}
		if i == 2 {
			if !changed || updated.Values.RetryInterval <= testValues().RetryInterval {
				t.Fatalf("repeated failures did not increase retry interval: %#v", updated)
			}
			if updated.Values.PoolTarget != testValues().PoolTarget {
				t.Fatalf("moderate failures changed pool size: %d", updated.Values.PoolTarget)
			}
		}
	}
}

func TestControllerShrinksPoolOnlyAfterPersistentSevereFailures(t *testing.T) {
	policy := testPolicy()
	policy.Cooldown = 0
	values := testValues()
	values.RetryInterval = policy.MaxRetryInterval
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	now := time.Unix(350, 0)

	baseline := healthyTelemetry(2, 1)
	if _, _, err := controller.ObserveAt(baseline, now); err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= severeSamplesToShrink; i++ {
		sample := healthyTelemetry(2, 1)
		sample.DialAttempts = i * 4
		sample.DialFailures = i * 3
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if i < severeSamplesToShrink && changed {
			t.Fatalf("severe failure window %d changed settings too early", i)
		}
		if i == severeSamplesToShrink {
			if !changed || updated.Values.PoolTarget != values.PoolTarget-1 {
				t.Fatalf("persistent severe failure response = %#v, changed=%v", updated, changed)
			}
		}
	}
}

func TestControllerUsesRTTAndProbeLossAsDegradationSignals(t *testing.T) {
	manager := controllerManager(t, ProfileLatency, 8, 0)
	controller := NewController(manager)
	now := time.Unix(375, 0)

	// RTT thresholds are profile-specific and should independently trigger
	// retry backoff after consecutive degraded observations.
	slowRTT := healthyTelemetry(2, 0)
	slowRTT.RTT = 400 * time.Millisecond
	for i := 0; i < degradedSamplesToBackoff; i++ {
		updated, changed, err := controller.ObserveAt(slowRTT, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if i == degradedSamplesToBackoff-1 && (!changed || updated.Values.RetryInterval <= testValues().RetryInterval) {
			t.Fatalf("high RTT did not trigger retry backoff: %#v", updated)
		}
	}

	// Use a fresh controller to isolate a cumulative probe-loss window.
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	controller = NewController(manager)
	baseline := Telemetry{ActiveConnections: 2, ConnectionDemand: 0.1, DemandValid: true}
	if _, _, err := controller.ObserveAt(baseline, now); err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 2; i++ {
		sample := baseline
		sample.RTTProbeAttempts = i * 2
		sample.RTTProbeFailures = i * 2
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if i == 2 && (!changed || updated.Values.RetryInterval <= testValues().RetryInterval) {
			t.Fatalf("repeated RTT probe loss did not trigger backoff: %#v", updated)
		}
	}
}

func TestControllerDecreasesPoolAfterSustainedLowDemandAndUtilization(t *testing.T) {
	policy := testPolicy()
	policy.Cooldown = 0
	values := testValues()
	policy.MinRetryInterval = values.RetryInterval
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	now := time.Unix(400, 0)
	sample := healthyTelemetry(0, 0)

	for i := 0; i < lowLoadSamplesToShrink-1; i++ {
		if _, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second)); err != nil || changed {
			t.Fatalf("low-load sample %d changed settings unexpectedly: changed=%v err=%v", i, changed, err)
		}
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(lowLoadSamplesToShrink-1)*10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.PoolTarget != testValues().PoolTarget-1 {
		t.Fatalf("low utilization update = %#v, changed=%v", updated, changed)
	}
}

func TestControllerHonorsCooldownAndDisabledPolicy(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 10*time.Second)
	controller := NewController(manager)
	now := time.Unix(500, 0)
	sample := healthyTelemetry(4, 1)

	for i := 0; i < highLoadSamplesToGrow; i++ {
		_, _, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
	}
	first := manager.Snapshot().Values.PoolTarget
	if first != testValues().PoolTarget+1 {
		t.Fatalf("initial pool target = %d, want %d", first, testValues().PoolTarget+1)
	}

	for i := 3; i < 12; i++ {
		_, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed {
			t.Fatal("controller changed settings inside cooldown")
		}
	}
	_, changed, err := controller.ObserveAt(sample, now.Add(12*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("controller did not resume adaptation after cooldown and sustained high pressure")
	}

	policy := manager.Snapshot().Policy
	policy.Enabled = false
	if _, err := manager.UpdatePolicy(policy); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		_, changed, err := controller.ObserveAt(healthyTelemetry(8, 4), now.Add(30*time.Second+time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed {
			t.Fatal("disabled controller changed runtime settings")
		}
	}
}

func TestControllerRecoversRetryIntervalAfterSustainedHealthySamples(t *testing.T) {
	policy := testPolicy()
	policy.Cooldown = 0
	values := testValues()
	values.RetryInterval = 2 * time.Second
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	sample := healthyTelemetry(2, 0.5)
	now := time.Unix(650, 0)

	for i := 0; i < healthySamplesToRecover-1; i++ {
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed || updated.Values.RetryInterval != values.RetryInterval {
			t.Fatalf("retry interval recovered before sufficient healthy samples: %#v", updated)
		}
	}

	updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(healthySamplesToRecover-1)*10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.RetryInterval >= values.RetryInterval {
		t.Fatalf("sustained healthy samples did not recover retry interval: %#v", updated)
	}
	if updated.Values.PoolTarget != values.PoolTarget {
		t.Fatalf("healthy recovery unexpectedly changed pool target: %d", updated.Values.PoolTarget)
	}
}

func TestControllerDoesNotResizeMultiplexedPoolWithoutPeerCapacity(t *testing.T) {
	policy := testPolicy()
	policy.MinRetryInterval = testValues().RetryInterval
	policy.Cooldown = 0
	values := testValues()
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	sample := healthyTelemetry(8, 5)
	sample.Multiplexed = true
	sample.ActiveStreams = 32
	now := time.Unix(675, 0)

	for i := 0; i < 12; i++ {
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed || updated.Values.PoolTarget != values.PoolTarget {
			t.Fatalf("MUX session pool changed without peer capacity information: %#v", updated)
		}
	}
}

func TestControllerKeepsRetryAdaptationForMUXButDoesNotResizeSessions(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	now := time.Unix(680, 0)

	sample := healthyTelemetry(8, 5)
	sample.Multiplexed = true
	sample.ActiveStreams = 32
	sample.RTT = 600 * time.Millisecond

	if _, changed, err := controller.ObserveAt(sample, now); err != nil || changed {
		t.Fatalf("first degraded MUX sample changed settings: changed=%v err=%v", changed, err)
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.RetryInterval <= testValues().RetryInterval {
		t.Fatalf("MUX retry interval did not back off: %#v", updated)
	}
	if updated.Values.PoolTarget != testValues().PoolTarget {
		t.Fatalf("MUX session pool changed despite unknown peer stream capacity: %#v", updated.Values)
	}
}

func TestControllerHonorsCooldownBeforeSeverePoolReduction(t *testing.T) {
	policy := testPolicy()
	policy.Cooldown = 60 * time.Second
	values := testValues()
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	now := time.Unix(690, 0)

	baseline := healthyTelemetry(2, 1)
	if _, _, err := controller.ObserveAt(baseline, now); err != nil {
		t.Fatal(err)
	}

	for i := uint64(1); i <= 5; i++ {
		sample := healthyTelemetry(2, 1)
		sample.DialAttempts = i * 4
		sample.DialFailures = i * 3
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if i == 2 && (!changed || updated.Values.RetryInterval <= values.RetryInterval) {
			t.Fatalf("initial severe health did not back off retry interval: %#v", updated)
		}
		if i >= 3 && updated.Values.PoolTarget != values.PoolTarget {
			t.Fatalf("pool target changed inside cooldown on observation %d: %#v", i, updated.Values)
		}
	}
	updated, changed, err := controller.ObserveAt(
		Telemetry{
			ActiveConnections: 2,
			ConnectionDemand:  1,
			DemandValid:       true,
			DialAttempts:      24,
			DialFailures:      18,
			RTT:               80 * time.Millisecond,
			RTTValid:          true,
		},
		now.Add(80*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.PoolTarget != values.PoolTarget-1 {
		t.Fatalf("severe pool reduction did not resume after cooldown: %#v", updated)
	}
}

func TestControllerTreatsCounterResetAsNewBaseline(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	now := time.Unix(700, 0)

	first := healthyTelemetry(2, 0.1)
	first.DialAttempts = 100
	first.DialFailures = 90
	if _, _, err := controller.ObserveAt(first, now); err != nil {
		t.Fatal(err)
	}

	reset := healthyTelemetry(2, 0.1)
	updated, changed, err := controller.ObserveAt(reset, now.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if changed || updated.Values.RetryInterval != testValues().RetryInterval || updated.Values.PoolTarget != testValues().PoolTarget {
		t.Fatalf("counter reset was misread as a failure window: %#v", updated)
	}
}

func TestControllerRejectsInvalidTelemetry(t *testing.T) {
	controller := NewController(controllerManager(t, ProfileBalanced, 8, 0))
	invalid := []Telemetry{
		{ActiveConnections: -1},
		{ConnectionDemand: -1},
		{ConnectionDemand: math.NaN()},
		{ConnectionDemand: math.Inf(1)},
		{DialAttempts: 1, DialFailures: 2},
		{RTTProbeAttempts: 1, RTTProbeFailures: 2},
		{ThroughputValid: true},
	}
	for i, sample := range invalid {
		if _, _, err := controller.ObserveAt(sample, time.Unix(int64(800+i), 0)); err == nil {
			t.Fatalf("invalid telemetry case %d was accepted: %#v", i, sample)
		}
	}
}

func TestControllerGrowsMUXPoolUsingNegotiatedPeerCapacity(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(0, 2)
	sample.Multiplexed = true
	sample.ActiveStreams = 32
	sample.PeerMuxCapacity = 8
	now := time.Unix(685, 0)

	for i := 0; i < highLoadSamplesToGrow-1; i++ {
		if _, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second)); err != nil || changed {
			t.Fatalf("MUX high-load sample %d changed settings unexpectedly: changed=%v err=%v", i, changed, err)
		}
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(20*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.PoolTarget != testValues().PoolTarget+1 {
		t.Fatalf("MUX high utilization did not grow the pool using negotiated capacity: %#v changed=%v", updated.Values, changed)
	}
}

func TestControllerShrinksMUXPoolAfterSustainedLowStreamUtilization(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(0, 0)
	sample.Multiplexed = true
	sample.ActiveStreams = 0
	sample.PeerMuxCapacity = 8
	now := time.Unix(686, 0)

	for i := 0; i < lowLoadSamplesToShrink-1; i++ {
		if _, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second)); err != nil || changed {
			t.Fatalf("MUX low-load sample %d changed settings unexpectedly: changed=%v err=%v", i, changed, err)
		}
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(lowLoadSamplesToShrink-1)*10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.PoolTarget != testValues().PoolTarget-1 {
		t.Fatalf("MUX low stream utilization did not shrink the pool: %#v changed=%v", updated.Values, changed)
	}
}

func TestControllerDoesNotSeverelyShrinkBusyMUXPool(t *testing.T) {
	policy := testPolicy()
	policy.Cooldown = 0
	values := testValues()
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	now := time.Unix(687, 0)

	baseline := healthyTelemetry(0, 0)
	baseline.Multiplexed = true
	baseline.PeerMuxCapacity = 8
	if _, _, err := controller.ObserveAt(baseline, now); err != nil {
		t.Fatal(err)
	}

	for i := uint64(1); i <= 5; i++ {
		sample := baseline
		sample.ActiveStreams = 24
		sample.DialAttempts = i * 4
		sample.DialFailures = i * 3
		updated, _, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if updated.Values.PoolTarget != values.PoolTarget {
			t.Fatalf("busy MUX pool was severely shrunk: %#v", updated.Values)
		}
	}
}

func TestControllerSeverelyShrinksIdleMUXPoolWithKnownCapacity(t *testing.T) {
	policy := testPolicy()
	policy.Cooldown = 0
	values := testValues()
	// Prevent retry backoff from changing the runtime revision and resetting
	// severe-failure hysteresis before the MUX pool reduction can be observed.
	policy.MinRetryInterval = values.RetryInterval
	policy.MaxRetryInterval = values.RetryInterval
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	controller := NewController(manager)
	now := time.Unix(688, 0)

	baseline := healthyTelemetry(0, 0)
	baseline.Multiplexed = true
	baseline.PeerMuxCapacity = 8
	if _, _, err := controller.ObserveAt(baseline, now); err != nil {
		t.Fatal(err)
	}

	var updated Snapshot
	for i := uint64(1); i <= severeSamplesToShrink; i++ {
		sample := baseline
		sample.DialAttempts = i * 4
		sample.DialFailures = i * 3
		var changed bool
		updated, changed, err = controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if i < severeSamplesToShrink && changed && updated.Values.PoolTarget != values.PoolTarget {
			t.Fatalf("MUX pool shrank before severe hysteresis completed: %#v", updated.Values)
		}
	}
	if updated.Values.PoolTarget != values.PoolTarget-1 {
		t.Fatalf("idle MUX pool did not shrink under severe failures with headroom: %#v", updated.Values)
	}
}

func TestControllerSuppressesPoolGrowthUnderHostResourcePressure(t *testing.T) {
	for _, sample := range []Telemetry{
		{HostCPUPercent: 95, HostCPUValid: true},
		{HostMemoryUsedPercent: 95, HostMemoryValid: true},
	} {
		values := testValues()
		policy := testPolicy()
		policy.Cooldown = 0
		policy.MinRetryInterval = values.RetryInterval
		manager, err := NewManager(policy, values)
		if err != nil {
			t.Fatal(err)
		}
		controller := NewController(manager)
		load := healthyTelemetry(4, 1)
		load.HostCPUPercent = sample.HostCPUPercent
		load.HostCPUValid = sample.HostCPUValid
		load.HostMemoryUsedPercent = sample.HostMemoryUsedPercent
		load.HostMemoryValid = sample.HostMemoryValid
		now := time.Unix(900, 0)

		for i := 0; i < highLoadSamplesToGrow+3; i++ {
			updated, changed, err := controller.ObserveAt(load, now.Add(time.Duration(i)*10*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			if changed || updated.Values.PoolTarget != values.PoolTarget {
				t.Fatalf("pool grew under host resource pressure: %#v", updated.Values)
			}
		}
	}
}

func TestControllerTreatsTCPRetransmissionsAsNetworkDegradation(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(2, 1)
	sample.TCPRetransmitValid = true
	sample.TCPRetransmitRate = 0.08
	sample.TCPOutSegments = 100
	now := time.Unix(910, 0)

	if _, changed, err := controller.ObserveAt(sample, now); err != nil || changed {
		t.Fatalf("first retransmission sample changed settings: changed=%v err=%v", changed, err)
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.RetryInterval <= testValues().RetryInterval {
		t.Fatalf("sustained TCP retransmissions did not trigger retry backoff: %#v", updated.Values)
	}
}

func TestControllerTreatsInterfaceDropsAsNetworkDegradation(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(2, 1)
	sample.InterfaceDropValid = true
	sample.InterfaceDropRate = 0.02
	sample.InterfacePackets = 100
	now := time.Unix(920, 0)

	if _, changed, err := controller.ObserveAt(sample, now); err != nil || changed {
		t.Fatalf("first interface drop sample changed settings: changed=%v err=%v", changed, err)
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.RetryInterval <= testValues().RetryInterval {
		t.Fatalf("sustained interface drops did not trigger retry backoff: %#v", updated.Values)
	}
}

func TestControllerDoesNotInferNetworkHealthFromHostPressureAlone(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := Telemetry{
		HostCPUPercent:        95,
		HostCPUValid:          true,
		HostMemoryUsedPercent: 95,
		HostMemoryValid:       true,
	}
	now := time.Unix(930, 0)

	for i := 0; i < 8; i++ {
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed || updated.Values != testValues() {
			t.Fatalf("controller adapted from host pressure without network health: %#v", updated.Values)
		}
	}
}

func TestControllerRejectsInvalidHostMetricValues(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(1, 1)
	sample.HostCPUValid = true
	sample.HostCPUPercent = 101
	if _, _, err := controller.Observe(sample); err == nil {
		t.Fatal("controller accepted host CPU utilization above 100 percent")
	}

	sample = healthyTelemetry(1, 1)
	sample.TCPRetransmitValid = true
	sample.TCPRetransmitRate = math.NaN()
	if _, _, err := controller.Observe(sample); err == nil {
		t.Fatal("controller accepted a non-finite TCP retransmission rate")
	}
}

func TestControllerSuppressesPoolGrowthForPeerHostPressure(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(8, 1)
	sample.PeerHostMetricsValid = true
	sample.PeerHostMetrics = HostMetrics{
		HostCPUPercent: 92,
		HostCPUValid:   true,
	}
	now := time.Unix(940, 0)

	for i := 0; i < highLoadSamplesToGrow+2; i++ {
		updated, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed || updated.Values.PoolTarget != testValues().PoolTarget {
			t.Fatalf("pool grew while peer host CPU was saturated: %#v", updated.Values)
		}
	}
}

func TestControllerUsesPeerRetransmissionsForNetworkDegradation(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := healthyTelemetry(2, 1)
	sample.PeerHostMetricsValid = true
	sample.PeerHostMetrics = HostMetrics{
		TCPRetransmitRate:  0.08,
		TCPRetransmitValid: true,
		TCPOutSegments:     100,
	}
	now := time.Unix(950, 0)

	if _, changed, err := controller.ObserveAt(sample, now); err != nil || changed {
		t.Fatalf("first peer retransmission sample changed settings: changed=%v err=%v", changed, err)
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.RetryInterval <= testValues().RetryInterval {
		t.Fatalf("peer TCP retransmissions did not trigger retry backoff: %#v", updated.Values)
	}
}

func TestControllerRejectsInvalidPeerHostTelemetry(t *testing.T) {
	controller := NewController(controllerManager(t, ProfileBalanced, 8, 0))
	sample := healthyTelemetry(1, 1)
	sample.PeerHostMetricsValid = true
	sample.PeerHostMetrics = HostMetrics{
		HostMemoryUsedPercent: 101,
		HostMemoryValid:       true,
	}
	if _, _, err := controller.Observe(sample); err == nil {
		t.Fatal("controller accepted peer memory utilization above 100 percent")
	}
}

func TestAdaptiveSocketBufferTargetUsesDirectionalBDPAndBounds(t *testing.T) {
	policy := controllerManager(t, ProfileBalanced, 8, 0).Snapshot().Policy
	sample := Telemetry{
		RTT:                  100 * time.Millisecond,
		RTTValid:             true,
		ThroughputValid:      true,
		SampleInterval:       10 * time.Second,
		ReceiveThroughputBPS: 10_000_000,
		SendThroughputBPS:    5 << 20,
	}
	target, valid := adaptiveSocketBufferTarget(policy, sample)
	if !valid {
		t.Fatal("valid RTT and throughput did not produce a socket-buffer target")
	}
	// 10 Mbit/s x 100 ms is 125,000 bytes of BDP; the target is
	// twice that amount, rounded up to a 4 KiB boundary.
	if target != 253952 {
		t.Fatalf("socket-buffer target = %d bytes; want 253952", target)
	}

	sample.SendThroughputBPS = 640 << 20
	target, valid = adaptiveSocketBufferTarget(policy, sample)
	if !valid || target != policy.MaxSocketBufferSize {
		t.Fatalf("socket-buffer target did not respect maximum: %d, valid=%v", target, valid)
	}
}

func TestAdaptiveSocketBufferGrowthAndReductionUseHysteresis(t *testing.T) {
	policy := controllerManager(t, ProfileBalanced, 8, 0).Snapshot().Policy
	current := 1 << 20
	target := 4 << 20
	var growSamples, shrinkSamples int

	for i := 0; i < bufferGrowthSamplesToApply-1; i++ {
		next, changed := adaptSocketBufferValue(
			current, target, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
			&growSamples, &shrinkSamples, true, true,
		)
		if changed || next != current {
			t.Fatalf("socket buffer grew before hysteresis completed: next=%d changed=%v", next, changed)
		}
	}
	next, changed := adaptSocketBufferValue(
		current, target, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
		&growSamples, &shrinkSamples, true, true,
	)
	if !changed || next != current+current/4 {
		t.Fatalf("socket buffer growth step = %d, changed=%v; want 25%% increase", next, changed)
	}

	current = next
	growSamples, shrinkSamples = 0, 0
	for i := 0; i < bufferReductionSamplesToApply-1; i++ {
		next, changed = adaptSocketBufferValue(
			current, 64<<10, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
			&growSamples, &shrinkSamples, true, true,
		)
		if changed || next != current {
			t.Fatalf("socket buffer shrank before hysteresis completed: next=%d changed=%v", next, changed)
		}
	}
	next, changed = adaptSocketBufferValue(
		current, 64<<10, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
		&growSamples, &shrinkSamples, true, true,
	)
	if !changed || next >= current || next < policy.MinSocketBufferSize {
		t.Fatalf("socket buffer reduction = %d, changed=%v; current=%d minimum=%d", next, changed, current, policy.MinSocketBufferSize)
	}
}

func TestAdaptiveSocketBufferDoesNotOverrideOSManagedDefaultForLowTarget(t *testing.T) {
	policy := controllerManager(t, ProfileBalanced, 8, 0).Snapshot().Policy
	current := 0
	var growSamples, shrinkSamples int
	for i := 0; i < bufferReductionSamplesToApply+2; i++ {
		next, changed := adaptSocketBufferValue(
			current, 128<<10, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
			&growSamples, &shrinkSamples, true, true,
		)
		if changed || next != 0 {
			t.Fatalf("OS-managed socket buffer was overridden by a low target: next=%d changed=%v", next, changed)
		}
	}
}

func TestAdaptiveSocketBufferGrowthRequiresEligibleSamples(t *testing.T) {
	policy := controllerManager(t, ProfileBalanced, 8, 0).Snapshot().Policy
	current := 1 << 20
	target := 4 << 20
	var growSamples, shrinkSamples int

	for i := 0; i < 6; i++ {
		next, changed := adaptSocketBufferValue(
			current, target, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
			&growSamples, &shrinkSamples, false, true,
		)
		if changed || next != current || growSamples != 0 {
			t.Fatalf("ineligible observation contributed to buffer growth: next=%d changed=%v samples=%d", next, changed, growSamples)
		}
	}

	for i := 0; i < bufferGrowthSamplesToApply-1; i++ {
		next, changed := adaptSocketBufferValue(
			current, target, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
			&growSamples, &shrinkSamples, true, true,
		)
		if changed || next != current {
			t.Fatalf("buffer grew before three eligible observations: next=%d changed=%v", next, changed)
		}
	}
	next, changed := adaptSocketBufferValue(
		current, target, policy.MinSocketBufferSize, policy.MaxSocketBufferSize,
		&growSamples, &shrinkSamples, true, true,
	)
	if !changed || next != current+current/4 {
		t.Fatalf("buffer did not grow after three eligible observations: next=%d changed=%v", next, changed)
	}
}

func TestAdaptiveConnectionTimersLengthenAndRecoverWithHysteresis(t *testing.T) {
	base := Values{KeepAlive: 30 * time.Second, Heartbeat: 40 * time.Second}
	current := base
	var growSamples, shrinkSamples int

	for i := 0; i < timerGrowthSamplesToApply-1; i++ {
		next, changed := adaptTimerValue(current.KeepAlive, 90*time.Second, base.KeepAlive, true, &growSamples, &shrinkSamples)
		if changed || next != current.KeepAlive {
			t.Fatalf("keepalive changed before hysteresis completed: %s", next)
		}
	}
	next, changed := adaptTimerValue(current.KeepAlive, 90*time.Second, base.KeepAlive, true, &growSamples, &shrinkSamples)
	if !changed || next <= current.KeepAlive {
		t.Fatalf("keepalive did not increase after eligible observations: %s", next)
	}
	current.KeepAlive = next

	growSamples, shrinkSamples = 0, 0
	for i := 0; i < timerReductionSamplesToApply-1; i++ {
		next, changed = adaptTimerValue(current.KeepAlive, base.KeepAlive, base.KeepAlive, true, &growSamples, &shrinkSamples)
		if changed || next != current.KeepAlive {
			t.Fatalf("keepalive recovered before hysteresis completed: %s", next)
		}
	}
	next, changed = adaptTimerValue(current.KeepAlive, base.KeepAlive, base.KeepAlive, true, &growSamples, &shrinkSamples)
	if !changed || next < base.KeepAlive {
		t.Fatalf("keepalive did not recover toward baseline: %s", next)
	}

	growSamples, shrinkSamples = 0, 0
	next, changed = adaptTimerValue(base.Heartbeat, time.Hour, base.Heartbeat, false, &growSamples, &shrinkSamples)
	if changed || next != base.Heartbeat || growSamples != 0 {
		t.Fatalf("blocked heartbeat growth was retained: %s samples=%d", next, growSamples)
	}
}
