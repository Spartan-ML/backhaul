package transport

import (
	"reflect"
	"strconv"
	"testing"
	"time"
)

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
	if got, ok := selector.selectAt(now.Add(59*time.Second)); !ok || got != "backup:3080" {
		t.Fatalf("selection before maximum cooldown = %q, %v; want backup", got, ok)
	}
	if got, ok := selector.selectAt(now.Add(60*time.Second)); !ok || got != "primary:3080" {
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
