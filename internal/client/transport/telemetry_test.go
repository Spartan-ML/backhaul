package transport

import (
	"context"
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

func TestWaitRetryIntervalAppliesRuntimeUpdateDuringWait(t *testing.T) {
	manager := retryTestManager(t, 5*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		time.Sleep(40 * time.Millisecond)
		values := manager.Snapshot().Values
		values.RetryInterval = 25 * time.Millisecond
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
	manager := retryTestManager(t, 25*time.Millisecond)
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
	if got := adaptiveDialTimeout(base, manager); got != 4*time.Second {
		t.Fatalf("RTT-informed timeout = %s, want 4s", got)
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
