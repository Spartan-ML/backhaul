package transport

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
)

func retryTestManager(t *testing.T, interval time.Duration) *runtimecfg.Manager {
	t.Helper()
	policy := runtimecfg.DefaultPolicy()
	values := runtimecfg.Values{
		PoolTarget:    1,
		RetryInterval: interval,
		KeepAlive:     30 * time.Second,
		Heartbeat:     30 * time.Second,
	}
	manager, err := runtimecfg.NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	return manager
}

func TestTelemetryCollectorAllowsUnconfiguredRuntimeSettings(t *testing.T) {
	if got := telemetryCollector(nil); got != nil {
		t.Fatalf("telemetryCollector(nil) = %v, want nil", got)
	}
	manager := retryTestManager(t, time.Second)
	if got := telemetryCollector(manager); got == nil || got != manager.Telemetry() {
		t.Fatal("telemetryCollector did not return the manager collector")
	}
}

func TestRecordDialFailureIfActiveIgnoresCancellation(t *testing.T) {
	manager := retryTestManager(t, time.Second)
	gate := &recoveryGate{}
	_, recordFailure := beginDialTelemetry(manager, gate, nil, "TCP")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	recordDialFailureIfActive(ctx, recordFailure)

	sample := manager.Telemetry().Snapshot(time.Now())
	if sample.DialAttempts != 1 || sample.DialFailures != 0 {
		t.Fatalf("cancelled dial telemetry = attempts %d, failures %d; want 1, 0", sample.DialAttempts, sample.DialFailures)
	}
	if got := gate.diagnostics(time.Now()).ConsecutiveFailures; got != 0 {
		t.Fatalf("cancelled dial recovery failures = %d, want 0", got)
	}
}

func TestBeginDialTelemetryRecordsOnlyFirstOutcome(t *testing.T) {
	manager := retryTestManager(t, time.Second)
	gate := &recoveryGate{}
	markSuccess, recordFailure := beginDialTelemetry(manager, gate, nil, "TCP")
	markSuccess()
	recordFailure()
	recordFailure()
	sample := manager.Telemetry().Snapshot(time.Now())
	if sample.DialAttempts != 1 || sample.DialFailures != 0 {
		t.Fatalf("success-first telemetry = attempts %d, failures %d; want 1, 0", sample.DialAttempts, sample.DialFailures)
	}
	if got := gate.diagnostics(time.Now()).ConsecutiveFailures; got != 0 {
		t.Fatalf("success-first recovery failures = %d, want 0", got)
	}

	failureManager := retryTestManager(t, time.Second)
	failureGate := &recoveryGate{}
	markSuccess, recordFailure = beginDialTelemetry(failureManager, failureGate, nil, "TCP")
	recordFailure()
	markSuccess()
	sample = failureManager.Telemetry().Snapshot(time.Now())
	if sample.DialAttempts != 1 || sample.DialFailures != 1 {
		t.Fatalf("failure-first telemetry = attempts %d, failures %d; want 1, 1", sample.DialAttempts, sample.DialFailures)
	}
	if got := failureGate.diagnostics(time.Now()).ConsecutiveFailures; got != 1 {
		t.Fatalf("failure-first recovery failures = %d, want 1", got)
	}
}

func TestBeginDialTelemetryConcurrentCallbacksAreExactlyOnce(t *testing.T) {
	manager := retryTestManager(t, time.Second)
	gate := &recoveryGate{}
	markSuccess, recordFailure := beginDialTelemetry(manager, gate, nil, "TCP")
	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := 0; i < 32; i++ {
		workers.Add(2)
		go func() { defer workers.Done(); <-start; markSuccess() }()
		go func() { defer workers.Done(); <-start; recordFailure() }()
	}
	close(start)
	workers.Wait()
	sample := manager.Telemetry().Snapshot(time.Now())
	if sample.DialAttempts != 1 || sample.DialFailures > 1 {
		t.Fatalf("concurrent telemetry = attempts %d, failures %d; want 1 attempt and at most 1 failure", sample.DialAttempts, sample.DialFailures)
	}
	if got := gate.diagnostics(time.Now()).ConsecutiveFailures; got != uint32(sample.DialFailures) {
		t.Fatalf("concurrent outcome mismatch: telemetry failures %d, recovery failures %d", sample.DialFailures, got)
	}
}

func TestWaitRetryIntervalAppliesRuntimeUpdateDuringWait(t *testing.T) {
	manager := retryTestManager(t, 5*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		time.Sleep(40 * time.Millisecond)
		values := manager.Snapshot().Values
		values.RetryInterval = 150 * time.Millisecond
		_, _ = manager.UpdateValues(values)
	}()

	start := time.Now()
	if !waitRetryInterval(ctx, manager, 5*time.Second) {
		t.Fatal("retry wait ended without timer expiry")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("runtime retry update was not applied during wait: elapsed %s", elapsed)
	}
}

func TestWaitRetryIntervalAppliesLongerRuntimeUpdate(t *testing.T) {
	manager := retryTestManager(t, 100*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		time.Sleep(20 * time.Millisecond)
		values := manager.Snapshot().Values
		values.RetryInterval = 300 * time.Millisecond
		_, _ = manager.UpdateValues(values)
	}()

	start := time.Now()
	if !waitRetryInterval(ctx, manager, 100*time.Millisecond) {
		t.Fatal("retry wait ended without timer expiry")
	}
	elapsed := time.Since(start)
	if elapsed < 220*time.Millisecond || elapsed > time.Second {
		t.Fatalf("longer runtime retry interval was not applied: elapsed %s", elapsed)
	}
}

func TestWaitRetryIntervalUsesCurrentRuntimeValue(t *testing.T) {
	manager := retryTestManager(t, 150*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	start := time.Now()
	if !waitRetryInterval(ctx, manager, 5*time.Second) {
		t.Fatal("retry wait ended without timer expiry")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("current runtime retry interval was not used: elapsed %s", elapsed)
	}
}

func TestWaitRetryIntervalStopsOnContextCancellation(t *testing.T) {
	manager := retryTestManager(t, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)

	go func() {
		done <- waitRetryInterval(ctx, manager, time.Hour)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case completed := <-done:
		if completed {
			t.Fatal("canceled retry wait reported timer expiry")
		}
	case <-time.After(time.Second):
		t.Fatal("retry wait did not stop after context cancellation")
	}
}

func TestJitterRetryIntervalStaysWithinTwentyPercent(t *testing.T) {
	for _, base := range []time.Duration{time.Nanosecond, 10 * time.Millisecond, time.Second, time.Minute} {
		minimum := base - base*retryJitterPercent/100
		maximum := base + base*retryJitterPercent/100
		for i := 0; i < 100; i++ {
			got := jitterRetryInterval(base)
			if got < minimum || got > maximum {
				t.Fatalf("jittered retry interval %s outside [%s,%s] for base %s", got, minimum, maximum, base)
			}
		}
	}
	if got := jitterRetryInterval(0); got != 0 {
		t.Fatalf("zero retry interval changed to %s", got)
	}
}

func TestAdaptiveDialTimeoutUsesFreshRTTAndCapsAtFourTimesBase(t *testing.T) {
	manager := retryTestManager(t, time.Second)
	base := 2 * time.Second

	if got := adaptiveDialTimeout(base, manager); got != base {
		t.Fatalf("timeout without RTT = %s, want %s", got, base)
	}

	manager.Telemetry().RecordRTT(2*time.Second, time.Now())
	if got := adaptiveDialTimeout(base, manager); got != 6*time.Second {
		t.Fatalf("RTT-informed timeout = %s, want 6s", got)
	}

	manager.Telemetry().RecordRTT(20*time.Second, time.Now())
	if got := adaptiveDialTimeout(base, manager); got != 4*base {
		t.Fatalf("timeout exceeded cap: got %s, cap %s", got, 4*base)
	}
}

func TestAdaptiveDialTimeoutIgnoresStaleRTT(t *testing.T) {
	manager := retryTestManager(t, time.Second)
	manager.Telemetry().RecordRTT(10*time.Second, time.Now().Add(-31*time.Second))
	base := 3 * time.Second
	if got := adaptiveDialTimeout(base, manager); got != base {
		t.Fatalf("stale RTT changed dial timeout: got %s, want %s", got, base)
	}
}
