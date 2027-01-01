package transport

import (
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
)

// EndpointRecoveryDiagnostic deliberately omits endpoint addresses and other
// connection identity. Index follows configured priority order.
type EndpointRecoveryDiagnostic struct {
	Index               int    `json:"index"`
	State               string `json:"state"`
	ConsecutiveFailures uint32 `json:"consecutiveFailures"`
	CooldownRemainingMS int64  `json:"cooldownRemainingMs"`
	HalfOpenProbe       bool   `json:"halfOpenProbe"`
	InFlightDials       int    `json:"inFlightDials"`
}

// RecoveryDiagnostics is a sanitized point-in-time view. It contains no
// addresses, tokens, certificate details, peer IDs, or traffic payload data.
type RecoveryDiagnostics struct {
	GeneratedAt      time.Time                    `json:"generatedAt"`
	Transport        string                       `json:"transport"`
	ControlConnected bool                         `json:"controlConnected"`
	RuntimeRevision  uint64                       `json:"runtimeRevision,omitempty"`
	AdaptiveProfile  string                       `json:"adaptiveProfile,omitempty"`
	EndpointCount    int                          `json:"endpointCount"`
	Endpoints        []EndpointRecoveryDiagnostic `json:"endpoints"`
	PoolRecovery     RecoveryGateDiagnostic       `json:"poolRecovery"`
	Telemetry        RecoveryTelemetryDiagnostic  `json:"telemetry"`
}

type RecoveryGateDiagnostic struct {
	ConsecutiveFailures uint32 `json:"consecutiveFailures"`
	BackoffMS           int64  `json:"backoffMs"`
	NextAttemptInMS     int64  `json:"nextAttemptInMs"`
}

type RecoveryTelemetryDiagnostic struct {
	RTTMS              float64 `json:"rttMs,omitempty"`
	RTTVariationMS     float64 `json:"rttVariationMs,omitempty"`
	RTTValid           bool    `json:"rttValid"`
	ThroughputBPS      uint64  `json:"throughputBps,omitempty"`
	ThroughputValid    bool    `json:"throughputValid"`
	ActiveConnections  int     `json:"activeConnections"`
	ActiveStreams      int     `json:"activeStreams"`
	DialAttempts       uint64  `json:"dialAttempts"`
	DialFailures       uint64  `json:"dialFailures"`
	HostCPUPercent     float64 `json:"hostCpuPercent,omitempty"`
	HostCPUValid       bool    `json:"hostCpuValid"`
	HostMemoryPercent  float64 `json:"hostMemoryPercent,omitempty"`
	HostMemoryValid    bool    `json:"hostMemoryValid"`
	TCPRetransmitRate  float64 `json:"tcpRetransmitRate,omitempty"`
	TCPRetransmitValid bool    `json:"tcpRetransmitValid"`
	InterfaceDropRate  float64 `json:"interfaceDropRate,omitempty"`
	InterfaceDropValid bool    `json:"interfaceDropValid"`
	PeerMetricsFresh   bool    `json:"peerMetricsFresh"`
}

func controlChannelConnected(channelPresent, reconnectPending bool) bool {
	return channelPresent && !reconnectPending
}

func buildRecoveryDiagnostics(transport string, connected bool, selector *EndpointSelector, gate *recoveryGate, manager *runtimecfg.Manager, now time.Time) RecoveryDiagnostics {
	if now.IsZero() {
		now = time.Now()
	}
	result := RecoveryDiagnostics{
		GeneratedAt:      now.UTC(),
		Transport:        transport,
		ControlConnected: connected,
		Endpoints:        make([]EndpointRecoveryDiagnostic, 0),
	}
	if selector != nil {
		result.Endpoints = selector.Diagnostics(now)
		result.EndpointCount = len(result.Endpoints)
	}
	if gate != nil {
		result.PoolRecovery = gate.diagnostics(now)
	}
	if manager != nil {
		snapshot := manager.Snapshot()
		result.RuntimeRevision = snapshot.Revision
		result.AdaptiveProfile = string(snapshot.Policy.Profile)
		telemetry := manager.Telemetry().Snapshot(now)
		result.Telemetry = RecoveryTelemetryDiagnostic{
			RTTMS:              float64(telemetry.RTT) / float64(time.Millisecond),
			RTTVariationMS:     float64(telemetry.RTTVariation) / float64(time.Millisecond),
			RTTValid:           telemetry.RTTValid,
			ThroughputBPS:      telemetry.ThroughputBPS,
			ThroughputValid:    telemetry.ThroughputValid,
			ActiveConnections:  telemetry.ActiveConnections,
			ActiveStreams:      telemetry.ActiveStreams,
			DialAttempts:       telemetry.DialAttempts,
			DialFailures:       telemetry.DialFailures,
			HostCPUPercent:     telemetry.HostCPUPercent,
			HostCPUValid:       telemetry.HostCPUValid,
			HostMemoryPercent:  telemetry.HostMemoryUsedPercent,
			HostMemoryValid:    telemetry.HostMemoryValid,
			TCPRetransmitRate:  telemetry.TCPRetransmitRate,
			TCPRetransmitValid: telemetry.TCPRetransmitValid,
			InterfaceDropRate:  telemetry.InterfaceDropRate,
			InterfaceDropValid: telemetry.InterfaceDropValid,
			PeerMetricsFresh:   telemetry.PeerHostMetricsValid,
		}
	}
	return result
}
