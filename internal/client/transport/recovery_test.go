package transport

import (
	"testing"
	"time"
)

func TestRecoveryGateBacksOffAfterFailedDial(t *testing.T) {
	gate := &recoveryGate{}
	now := time.Now()

	gate.recordFailure(now, nil)
	if gate.allow(now.Add(500*time.Millisecond), nil) {
		t.Fatal("recovery gate allowed a retry before the initial backoff elapsed")
	}
	if !gate.allow(now.Add(time.Second), nil) {
		t.Fatal("recovery gate blocked retry after the initial backoff elapsed")
	}

	gate.recordFailure(now.Add(time.Second), nil)
	if gate.allow(now.Add(2*time.Second+time.Millisecond), nil) {
		t.Fatal("recovery gate allowed retry before the doubled backoff elapsed")
	}
	if !gate.allow(now.Add(3*time.Second), nil) {
		t.Fatal("recovery gate blocked retry after the doubled backoff elapsed")
	}
}

func TestRecoveryGateCapsExponentialBackoff(t *testing.T) {
	gate := &recoveryGate{}
	now := time.Now()
	for i := 0; i < 10; i++ {
		gate.recordFailure(now, nil)
	}
	if got := gate.backoff; got != maxRecoveryBackoff {
		t.Fatalf("recovery backoff = %s, want cap %s", got, maxRecoveryBackoff)
	}
}

func TestRecoveryGateExtendsBackoffDuringNetworkCongestion(t *testing.T) {
	manager := retryTestManager(t, time.Second)
	manager.Telemetry().RecordRTT(500*time.Millisecond, time.Now())
	gate := &recoveryGate{}
	now := time.Now()

	gate.recordFailure(now, manager)
	if gate.allow(now.Add(1500*time.Millisecond), manager) {
		t.Fatal("recovery gate allowed retry before congestion-adjusted backoff elapsed")
	}
	if !gate.allow(now.Add(2*time.Second), manager) {
		t.Fatal("recovery gate blocked retry after congestion-adjusted backoff elapsed")
	}
}

func TestRecoveryGateSuccessResetsBackoff(t *testing.T) {
	gate := &recoveryGate{}
	now := time.Now()
	for i := 0; i < 5; i++ {
		gate.recordFailure(now, nil)
	}
	gate.recordSuccess()
	if gate.backoff != 0 || gate.failures != 0 || !gate.nextAttempt.IsZero() {
		t.Fatalf("recovery gate state after success = %#v, want reset", gate)
	}
	if !gate.allow(now, nil) {
		t.Fatal("recovery gate blocked immediately after successful connection")
	}
}

func TestReplenishPoolWithRecoveryLaunchesAtMostOneWorker(t *testing.T) {
	gate := &recoveryGate{}
	var inUse int32
	launches := 0
	launch := func() bool {
		launches++
		inUse++
		return true
	}

	now := time.Now()
	if got := replenishPoolWithRecovery(4, &inUse, launch, gate, nil, now); got != 1 {
		t.Fatalf("initial replenishment launched %d workers, want 1", got)
	}
	gate.recordFailure(now, nil)
	if got := replenishPoolWithRecovery(4, &inUse, launch, gate, nil, now.Add(500*time.Millisecond)); got != 0 {
		t.Fatalf("second replenishment launched %d workers, want 0", got)
	}
	if launches != 1 {
		t.Fatalf("launch count = %d, want 1", launches)
	}
}
