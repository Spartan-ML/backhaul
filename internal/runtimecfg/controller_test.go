package runtimecfg

import (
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

func TestControllerIncreasesPoolAfterSustainedHighUtilization(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	sample := Telemetry{ActiveConnections: 4}
	now := time.Unix(100, 0)
	for i := 0; i < 2; i++ {
		if _, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*time.Second)); err != nil || changed {
			t.Fatalf("sample %d changed settings unexpectedly: changed=%v err=%v", i, changed, err)
		}
	}
	updated, changed, err := controller.ObserveAt(sample, now.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.PoolTarget != 5 {
		t.Fatalf("high utilization update = %#v, changed=%v; want pool target 5", updated, changed)
	}
}

func TestControllerUsesThroughputProfileAndRespectsPoolMaximum(t *testing.T) {
	manager := controllerManager(t, ProfileThroughput, 5, 0)
	controller := NewController(manager)
	sample := Telemetry{ActiveConnections: 4, ThroughputBPS: 20 << 20}
	now := time.Unix(200, 0)
	for i := 0; i < 3; i++ {
		_, _, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := manager.Snapshot().Values.PoolTarget; got != 5 {
		t.Fatalf("pool target = %d, want policy maximum 5", got)
	}
}

func TestControllerReducesPoolAndBacksOffOnRepeatedFailures(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	now := time.Unix(300, 0)
	highFailure := Telemetry{ActiveConnections: 4, DialAttempts: 4, DialFailures: 2}
	if _, changed, err := controller.ObserveAt(highFailure, now); err != nil || changed {
		t.Fatalf("first failure sample changed settings: changed=%v err=%v", changed, err)
	}
	updated, changed, err := controller.ObserveAt(
		Telemetry{ActiveConnections: 4, DialAttempts: 8, DialFailures: 4},
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("repeated dial failures did not change runtime settings")
	}
	if updated.Values.PoolTarget != 3 {
		t.Fatalf("pool target = %d, want 3 after sustained failures", updated.Values.PoolTarget)
	}
	if updated.Values.RetryInterval <= testValues().RetryInterval {
		t.Fatalf("retry interval did not back off: %s", updated.Values.RetryInterval)
	}
}

func TestControllerDecreasesPoolAfterSustainedLowUtilization(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 0)
	controller := NewController(manager)
	now := time.Unix(400, 0)
	for i := 0; i < 4; i++ {
		if _, changed, err := controller.ObserveAt(Telemetry{}, now.Add(time.Duration(i)*time.Second)); err != nil || changed {
			t.Fatalf("low-load sample %d changed settings unexpectedly: changed=%v err=%v", i, changed, err)
		}
	}
	updated, changed, err := controller.ObserveAt(Telemetry{}, now.Add(4*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !changed || updated.Values.PoolTarget != 3 {
		t.Fatalf("low utilization update = %#v, changed=%v; want pool target 3", updated, changed)
	}
}

func TestControllerHonorsCooldownAndDisabledPolicy(t *testing.T) {
	manager := controllerManager(t, ProfileBalanced, 8, 10*time.Second)
	controller := NewController(manager)
	now := time.Unix(500, 0)
	sample := Telemetry{ActiveConnections: 4}
	for i := 0; i < 3; i++ {
		_, _, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
	}
	first := manager.Snapshot().Values.PoolTarget
	for i := 3; i < 6; i++ {
		_, changed, err := controller.ObserveAt(sample, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed {
			t.Fatal("controller changed settings inside cooldown")
		}
	}
	if got := manager.Snapshot().Values.PoolTarget; got != first {
		t.Fatalf("pool target changed inside cooldown: %d -> %d", first, got)
	}

	policy := manager.Snapshot().Policy
	policy.Enabled = false
	if _, err := manager.UpdatePolicy(policy); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		_, changed, err := controller.ObserveAt(Telemetry{ActiveConnections: 8}, now.Add(20*time.Second+time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if changed {
			t.Fatal("disabled controller changed runtime settings")
		}
	}
}

func TestControllerRejectsInvalidTelemetry(t *testing.T) {
	controller := NewController(controllerManager(t, ProfileBalanced, 8, 0))
	if _, _, err := controller.ObserveAt(Telemetry{ActiveConnections: -1}, time.Now()); err == nil {
		t.Fatal("negative active connection count was accepted")
	}
	if _, _, err := controller.ObserveAt(Telemetry{DialAttempts: 1, DialFailures: 2}, time.Now()); err == nil {
		t.Fatal("dial failures greater than attempts were accepted")
	}
}
