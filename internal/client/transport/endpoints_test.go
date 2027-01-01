package transport

import (
	"context"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestCancelledEndpointFailureReleasesAttemptWithoutCooldown(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	now := time.Now()
	attempt, ok := selector.selectAttemptAt(now)
	if !ok || attempt.Address != "primary:3080" {
		t.Fatalf("initial attempt = %#v, %v; want primary", attempt, ok)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	completeEndpointAttemptFailure(ctx, selector, attempt, nil)

	next, ok := selector.selectAttemptAt(now)
	if !ok || next.Address != "primary:3080" {
		t.Fatalf("selection after cancelled attempt = %#v, %v; want primary without cooldown", next, ok)
	}
}

func TestEndpointSelectorControlFailureUsesCongestionAwareCooldown(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	manager := retryTestManager(t, time.Second)
	manager.Telemetry().RecordRTT(600*time.Millisecond, time.Now())

	selector.MarkFailure("primary:3080", manager)
	diagnostics := selector.Diagnostics(time.Now())
	if len(diagnostics) != 2 {
		t.Fatalf("endpoint diagnostics count = %d, want 2", len(diagnostics))
	}
	if diagnostics[0].CooldownRemainingMS < 1000 || diagnostics[0].CooldownRemainingMS > 2000 {
		t.Fatalf("congested control-channel cooldown = %d ms, want approximately 2000 ms", diagnostics[0].CooldownRemainingMS)
	}
}

func TestEndpointSelectorFailsOverAndPrefersRecoveredPrimary(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary.example:3080", "backup.example:3080"})
	now := time.Now()

	if got, ok := selector.selectAt(now); !ok || got != "primary.example:3080" {
		t.Fatalf("initial selection = %q, %v; want primary", got, ok)
	}
	selector.markFailureAt("primary.example:3080", now)

	if got, ok := selector.selectAt(now); !ok || got != "backup.example:3080" {
		t.Fatalf("selection after primary failure = %q, %v; want backup", got, ok)
	}

	// The primary remains unavailable until its cooldown expires.
	if got, ok := selector.selectAt(now.Add(500 * time.Millisecond)); !ok || got != "backup.example:3080" {
		t.Fatalf("selection during primary cooldown = %q, %v; want backup", got, ok)
	}

	// After cooldown, exactly one worker receives the half-open primary probe.
	probeTime := now.Add(time.Second)
	if got, ok := selector.selectAt(probeTime); !ok || got != "primary.example:3080" {
		t.Fatalf("recovery probe selection = %q, %v; want primary", got, ok)
	}
	if got, ok := selector.selectAt(probeTime); !ok || got != "backup.example:3080" {
		t.Fatalf("concurrent selection during half-open probe = %q, %v; want backup", got, ok)
	}

	selector.MarkSuccess("primary.example:3080")
	if got, ok := selector.selectAt(probeTime); !ok || got != "primary.example:3080" {
		t.Fatalf("selection after primary recovery = %q, %v; want primary", got, ok)
	}
}

func TestEndpointSelectorAppliesBoundedExponentialCooldown(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	now := time.Now()
	for i := 0; i < 10; i++ {
		selector.markFailureAt("primary:3080", now)
	}
	if got, ok := selector.selectAt(now.Add(59 * time.Second)); !ok || got != "backup:3080" {
		t.Fatalf("selection before maximum cooldown = %q, %v; want backup", got, ok)
	}
	if got, ok := selector.selectAt(now.Add(60 * time.Second)); !ok || got != "primary:3080" {
		t.Fatalf("selection after maximum cooldown = %q, %v; want primary probe", got, ok)
	}
}

func TestEndpointSelectorReleasesAbortedProbe(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	now := time.Now()
	selector.markFailureAt("primary:3080", now)
	if got, ok := selector.selectAt(now.Add(time.Second)); !ok || got != "primary:3080" {
		t.Fatalf("half-open probe = %q, %v; want primary", got, ok)
	}
	selector.ReleaseProbe("primary:3080")
	if got, ok := selector.selectAt(now.Add(time.Second)); !ok || got != "primary:3080" {
		t.Fatalf("released probe = %q, %v; want primary", got, ok)
	}
}

func TestEndpointSelectorDeduplicatesAndCapsAddresses(t *testing.T) {
	addresses := []string{"primary:1", "backup:2", "primary:1"}
	for i := 0; i < 10; i++ {
		addresses = append(addresses, "extra:"+strconv.Itoa(i))
	}
	selector := NewEndpointSelector(addresses)
	got := selector.Addresses()
	if len(got) != maxRemoteEndpoints {
		t.Fatalf("endpoint count = %d, want %d", len(got), maxRemoteEndpoints)
	}
	if !reflect.DeepEqual(got[:2], []string{"primary:1", "backup:2"}) {
		t.Fatalf("endpoint order/deduplication = %#v", got[:2])
	}
}

func TestEndpointSelectorIgnoresSupersededAttemptResults(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	now := time.Now()

	first, ok := selector.selectAttemptAt(now)
	if !ok || first.Address != "primary:3080" {
		t.Fatalf("first attempt = %#v, %v; want primary", first, ok)
	}
	if !selector.CompleteFailure(first, now) {
		t.Fatal("first attempt failure was not recorded")
	}

	recovery, ok := selector.selectAttemptAt(now.Add(time.Second))
	if !ok || recovery.Address != "primary:3080" {
		t.Fatalf("recovery attempt = %#v, %v; want primary", recovery, ok)
	}
	if !selector.CompleteSuccess(recovery) {
		t.Fatal("recovery success was not recorded")
	}

	if selector.CompleteFailure(first, now.Add(2*time.Second)) {
		t.Fatal("superseded failure changed recovered endpoint health")
	}
	if selector.CompleteSuccess(first) {
		t.Fatal("superseded success was accepted")
	}
	if got, ok := selector.selectAt(now.Add(2 * time.Second)); !ok || got != "primary:3080" {
		t.Fatalf("endpoint after stale completions = %q, %v; want recovered primary", got, ok)
	}
}

func TestEndpointSelectorIgnoresCancelledAttemptCompletion(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	attempt, ok := selector.selectAttemptAt(time.Now())
	if !ok {
		t.Fatal("expected initial endpoint attempt")
	}
	selector.ReleaseAttempt(attempt)
	if selector.CompleteSuccess(attempt) {
		t.Fatal("cancelled endpoint attempt success was accepted")
	}
	if selector.CompleteFailure(attempt, time.Now()) {
		t.Fatal("cancelled endpoint attempt failure was accepted")
	}
	if got, ok := selector.selectAt(time.Now()); !ok || got != "primary:3080" {
		t.Fatalf("endpoint after cancelled completion = %q, %v; want primary", got, ok)
	}
}

func TestEndpointSelectorRejectsLateHalfOpenProbeResult(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	now := time.Now()
	selector.markFailureAt("primary:3080", now)

	probe, ok := selector.selectAttemptAt(now.Add(time.Second))
	if !ok || probe.Address != "primary:3080" {
		t.Fatalf("half-open probe = %#v, %v; want primary", probe, ok)
	}
	if !selector.CompleteSuccess(probe) {
		t.Fatal("half-open probe success was not accepted")
	}
	if selector.CompleteFailure(probe, now.Add(3*time.Second)) {
		t.Fatal("late half-open probe failure overrode successful recovery")
	}
	if got, ok := selector.selectAt(now.Add(3 * time.Second)); !ok || got != "primary:3080" {
		t.Fatalf("endpoint after late probe failure = %q, %v; want primary", got, ok)
	}
}

func TestEndpointSelectorConcurrentAttemptsResolveByHealthGeneration(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	now := time.Now()
	first, ok := selector.selectAttemptAt(now)
	if !ok {
		t.Fatal("first concurrent attempt was not selected")
	}
	second, ok := selector.selectAttemptAt(now)
	if !ok || second.Address != first.Address || second.Generation != first.Generation {
		t.Fatalf("second concurrent attempt = %#v, %v; want same endpoint generation", second, ok)
	}

	if !selector.CompleteFailure(first, now) {
		t.Fatal("first concurrent failure was not recorded")
	}
	if !selector.CompleteSuccess(second) {
		t.Fatal("later successful concurrent attempt did not recover endpoint")
	}
	if selector.CompleteFailure(first, now.Add(time.Second)) {
		t.Fatal("late failure overrode successful concurrent recovery")
	}
	if got, ok := selector.selectAt(now.Add(time.Second)); !ok || got != "primary:3080" {
		t.Fatalf("endpoint after concurrent recovery = %q, %v; want primary", got, ok)
	}
}

func TestEndpointSelectorConcurrentFailuresIncreaseCooldown(t *testing.T) {
	selector := NewEndpointSelector([]string{"primary:3080", "backup:3080"})
	now := time.Now()
	first, _ := selector.selectAttemptAt(now)
	second, _ := selector.selectAttemptAt(now)
	if !selector.CompleteFailure(first, now) || !selector.CompleteFailure(second, now.Add(time.Second)) {
		t.Fatal("both in-flight failures should contribute to endpoint cooldown")
	}
	if got, ok := selector.selectAt(now.Add(2 * time.Second)); !ok || got != "backup:3080" {
		t.Fatalf("selection after concurrent failures = %q, %v; want backup", got, ok)
	}
	if got, ok := selector.selectAt(now.Add(2999 * time.Millisecond)); !ok || got != "backup:3080" {
		t.Fatalf("selection before doubled cooldown = %q, %v; want backup", got, ok)
	}
	if got, ok := selector.selectAt(now.Add(4 * time.Second)); !ok || got != "primary:3080" {
		t.Fatalf("selection after doubled cooldown = %q, %v; want primary probe", got, ok)
	}
}
