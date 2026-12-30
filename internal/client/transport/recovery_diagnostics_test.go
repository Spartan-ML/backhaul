package transport

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
)

func TestRecoveryDiagnosticsSanitizesEndpointIdentity(t *testing.T) {
	now := time.Now()
	selector := NewEndpointSelector([]string{"secret-host.example:3080", "backup-private.example:3080"})
	selector.markFailureAt("secret-host.example:3080", now)
	manager := retryTestManager(t, time.Second)
	manager.Telemetry().RecordRTT(120*time.Millisecond, now)
	gate := &recoveryGate{}
	gate.recordFailure(now, nil)

	snapshot := buildRecoveryDiagnostics("TCP", true, selector, gate, manager, now)
	encoded, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	body := string(encoded)
	if strings.Contains(body, "secret-host") || strings.Contains(body, "backup-private") || strings.Contains(body, "3080") {
		t.Fatalf("diagnostics leaked endpoint identity: %s", body)
	}
	if snapshot.EndpointCount != 2 || len(snapshot.Endpoints) != 2 {
		t.Fatalf("endpoint count = %d, entries = %d; want 2", snapshot.EndpointCount, len(snapshot.Endpoints))
	}
	if snapshot.Endpoints[0].State != "cooldown" || snapshot.Endpoints[0].ConsecutiveFailures != 1 {
		t.Fatalf("primary endpoint diagnostic = %#v", snapshot.Endpoints[0])
	}
	if !snapshot.ControlConnected || snapshot.Transport != "TCP" {
		t.Fatalf("connection diagnostic = %#v", snapshot)
	}
	if snapshot.PoolRecovery.ConsecutiveFailures != 1 || snapshot.PoolRecovery.NextAttemptInMS <= 0 {
		t.Fatalf("pool recovery diagnostic = %#v", snapshot.PoolRecovery)
	}
	if !snapshot.Telemetry.RTTValid || snapshot.Telemetry.RTTMS != 120 {
		t.Fatalf("telemetry diagnostic = %#v", snapshot.Telemetry)
	}
}

func TestRecoveryDiagnosticsMarksUnavailableTelemetry(t *testing.T) {
	snapshot := buildRecoveryDiagnostics("UDP", false, nil, nil, nil, time.Now())
	if snapshot.ControlConnected || snapshot.EndpointCount != 0 || snapshot.Telemetry.RTTValid {
		t.Fatalf("empty recovery diagnostics = %#v", snapshot)
	}
	if snapshot.Endpoints == nil {
		t.Fatal("endpoint list should be an empty JSON array, not null")
	}
}

func TestRecoveryGateDiagnosticsIsReadOnly(t *testing.T) {
	gate := &recoveryGate{}
	now := time.Now()
	gate.recordFailure(now, nil)
	before := gate.diagnostics(now)
	_ = gate.diagnostics(now.Add(500 * time.Millisecond))
	after := gate.diagnostics(now)
	if before != after {
		t.Fatalf("diagnostic read mutated recovery gate: before %#v after %#v", before, after)
	}
}

var _ = runtimecfg.ProfileBalanced
