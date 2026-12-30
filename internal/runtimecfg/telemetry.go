package runtimecfg

import (
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// TelemetryCollector stores transport counters independently from runtime
// configuration revisions. Counters are safe to update from transport workers;
// Snapshot is intended to be called by one periodic sampler.
const PeerHostMetricsTTL = 30 * time.Second

type TelemetryCollector struct {
	activeConnections atomic.Int64
	activeStreams     atomic.Int64
	multiplexed       atomic.Bool
	peerMuxCapacity   atomic.Int64
	connectionDemand   atomic.Uint64
	demandValid        atomic.Bool
	dialAttempts       atomic.Uint64
	dialFailures       atomic.Uint64
	probeAttempts      atomic.Uint64
	probeFailures      atomic.Uint64
	bytesReceived      atomic.Uint64
	bytesSent          atomic.Uint64

	rttMu          sync.RWMutex
	smoothedRTT    time.Duration
	rttVariation   time.Duration
	lastRTTSample  time.Time
	hasRTTSample   bool

	sampleMu       sync.Mutex
	lastSampleAt   time.Time
	lastSampleReceived uint64
	lastSampleSent     uint64

	hostMetricsMu      sync.RWMutex
	hostSampler        hostMetricsSampler
	hostMetrics        HostMetrics
	peerHostMetrics    HostMetrics
	peerHostMetricsAt  time.Time
}

// NewTelemetryCollector creates an empty transport telemetry collector.
func NewTelemetryCollector() *TelemetryCollector {
	return &TelemetryCollector{}
}

// SampleHostMetrics refreshes system-wide CPU, memory, TCP retransmission,
// and interface-drop counters. Unsupported operating-system counters remain
// invalid rather than being reported as zero.
func (c *TelemetryCollector) SampleHostMetrics() {
	if c == nil {
		return
	}
	metrics := c.hostSampler.sample()
	c.hostMetricsMu.Lock()
	c.hostMetrics = metrics
	c.hostMetricsMu.Unlock()
}

// HostMetricsSnapshot returns the most recently sampled local host metrics.
func (c *TelemetryCollector) HostMetricsSnapshot() HostMetrics {
	if c == nil {
		return HostMetrics{}
	}
	c.hostMetricsMu.RLock()
	defer c.hostMetricsMu.RUnlock()
	return c.hostMetrics
}

// SetPeerHostMetrics stores a validated remote sample and its local receipt time.
// The receipt timestamp avoids relying on clocks synchronized across the tunnel.
func (c *TelemetryCollector) SetPeerHostMetrics(metrics HostMetrics, receivedAt time.Time) {
	if c == nil {
		return
	}
	if receivedAt.IsZero() {
		receivedAt = time.Now()
	}
	c.hostMetricsMu.Lock()
	c.peerHostMetrics = metrics
	c.peerHostMetricsAt = receivedAt
	c.hostMetricsMu.Unlock()
}

// ClearPeerHostMetrics invalidates all remote measurements for a disconnected peer.
func (c *TelemetryCollector) ClearPeerHostMetrics() {
	if c == nil {
		return
	}
	c.hostMetricsMu.Lock()
	c.peerHostMetrics = HostMetrics{}
	c.peerHostMetricsAt = time.Time{}
	c.hostMetricsMu.Unlock()
}

func (c *TelemetryCollector) RecordDialAttempt() {
	if c != nil {
		c.dialAttempts.Add(1)
	}
}

func (c *TelemetryCollector) RecordDialFailure() {
	if c != nil {
		c.dialFailures.Add(1)
	}
}

func (c *TelemetryCollector) RecordRTTProbeAttempt() {
	if c != nil {
		c.probeAttempts.Add(1)
	}
}

func (c *TelemetryCollector) RecordRTTProbeFailure() {
	if c != nil {
		c.probeFailures.Add(1)
	}
}

// AddActiveConnections adjusts the number of established tunnel connections.
// Negative deltas are clamped so a duplicate cleanup cannot underflow the gauge.
func (c *TelemetryCollector) AddActiveConnections(delta int) {
	if c == nil || delta == 0 {
		return
	}
	for {
		current := c.activeConnections.Load()
		next := current + int64(delta)
		if next < 0 {
			next = 0
		}
		if c.activeConnections.CompareAndSwap(current, next) {
			return
		}
	}
}

// AddActiveStreams adjusts the number of currently active multiplexed streams.
// Negative deltas are clamped so duplicate cleanup cannot underflow the gauge.
func (c *TelemetryCollector) AddActiveStreams(delta int) {
	if c == nil || delta == 0 {
		return
	}
	for {
		current := c.activeStreams.Load()
		next := current + int64(delta)
		if next < 0 {
			next = 0
		}
		if c.activeStreams.CompareAndSwap(current, next) {
			return
		}
	}
}

// SetMultiplexed marks the manager as using persistent multiplexed sessions.
// Such sessions are not equivalent to occupied single-stream tunnel slots.
func (c *TelemetryCollector) SetMultiplexed(enabled bool) {
	if c != nil {
		c.multiplexed.Store(enabled)
	}
}

const MaxPeerMuxCapacity = 64

// SetPeerMuxCapacity records the authenticated peer's per-session stream limit.
// A zero value means that the peer has not advertised a usable MUX capacity.
func (c *TelemetryCollector) SetPeerMuxCapacity(capacity int) {
	if c == nil {
		return
	}
	if capacity < 0 || capacity > MaxPeerMuxCapacity {
		capacity = 0
	}
	c.peerMuxCapacity.Store(int64(capacity))
}

// SetConnectionDemand records the normalized remote connection-request demand
// observed by the pool supervisor during its latest sampling window. Callers
// provide the average request rate (requests per second), not a user count.
func (c *TelemetryCollector) SetConnectionDemand(demand float64) {
	if c == nil {
		return
	}
	if math.IsNaN(demand) || math.IsInf(demand, 0) || demand < 0 {
		demand = 0
	}
	c.connectionDemand.Store(math.Float64bits(demand))
	c.demandValid.Store(true)
}

func (c *TelemetryCollector) RecordReceivedBytes(count uint64) {
	if c != nil && count > 0 {
		c.bytesReceived.Add(count)
	}
}

func (c *TelemetryCollector) RecordSentBytes(count uint64) {
	if c != nil && count > 0 {
		c.bytesSent.Add(count)
	}
}

// RecordRTT updates an exponentially smoothed RTT and RTT-variation estimate.
// Invalid or non-positive samples are ignored.
func (c *TelemetryCollector) RecordRTT(sample time.Duration, at time.Time) {
	if c == nil || sample <= 0 {
		return
	}
	if at.IsZero() {
		at = time.Now()
	}

	c.rttMu.Lock()
	defer c.rttMu.Unlock()
	if !c.hasRTTSample {
		c.smoothedRTT = sample
		c.rttVariation = 0
		c.hasRTTSample = true
	} else {
		delta := c.smoothedRTT - sample
		if delta < 0 {
			delta = -delta
		}
		c.rttVariation = (3*c.rttVariation + delta) / 4
		c.smoothedRTT = (7*c.smoothedRTT + sample) / 8
	}
	c.lastRTTSample = at
}

// Snapshot returns cumulative counters and interval throughput. The first
// sample establishes a baseline, so ThroughputValid remains false until a
// positive sampling interval has elapsed.
func (c *TelemetryCollector) Snapshot(at time.Time) Telemetry {
	if c == nil {
		return Telemetry{}
	}
	if at.IsZero() {
		at = time.Now()
	}

	receivedBytes := c.bytesReceived.Load()
	sentBytes := c.bytesSent.Load()
	sample := Telemetry{
		ActiveConnections: int(c.activeConnections.Load()),
		ActiveStreams:     int(c.activeStreams.Load()),
		Multiplexed:       c.multiplexed.Load(),
		PeerMuxCapacity:   int(c.peerMuxCapacity.Load()),
		ConnectionDemand:  math.Float64frombits(c.connectionDemand.Load()),
		DemandValid:       c.demandValid.Load(),
		DialAttempts:      c.dialAttempts.Load(),
		DialFailures:      c.dialFailures.Load(),
		RTTProbeAttempts:  c.probeAttempts.Load(),
		RTTProbeFailures:  c.probeFailures.Load(),
		BytesReceived:     receivedBytes,
		BytesSent:         sentBytes,
	}

	c.hostMetricsMu.RLock()
	hostMetrics := c.hostMetrics
	peerHostMetrics := c.peerHostMetrics
	peerHostMetricsAt := c.peerHostMetricsAt
	c.hostMetricsMu.RUnlock()
	if !peerHostMetricsAt.IsZero() && !at.Before(peerHostMetricsAt) && at.Sub(peerHostMetricsAt) <= PeerHostMetricsTTL {
		sample.PeerHostMetrics = peerHostMetrics
		sample.PeerHostMetricsValid = true
	}
	sample.HostCPUPercent = hostMetrics.HostCPUPercent
	sample.HostCPUValid = hostMetrics.HostCPUValid
	sample.HostMemoryUsedPercent = hostMetrics.HostMemoryUsedPercent
	sample.HostMemoryValid = hostMetrics.HostMemoryValid
	sample.TCPRetransmitRate = hostMetrics.TCPRetransmitRate
	sample.TCPRetransmitValid = hostMetrics.TCPRetransmitValid
	sample.TCPOutSegments = hostMetrics.TCPOutSegments
	sample.InterfaceDropRate = hostMetrics.InterfaceDropRate
	sample.InterfaceDropValid = hostMetrics.InterfaceDropValid
	sample.InterfacePackets = hostMetrics.InterfacePackets

	c.sampleMu.Lock()
	if !c.lastSampleAt.IsZero() && at.After(c.lastSampleAt) {
		elapsed := at.Sub(c.lastSampleAt)
		if receivedBytes >= c.lastSampleReceived && sentBytes >= c.lastSampleSent {
			seconds := elapsed.Seconds()
			sample.ReceiveThroughputBPS = uint64(float64(receivedBytes-c.lastSampleReceived) * 8 / seconds)
			sample.SendThroughputBPS = uint64(float64(sentBytes-c.lastSampleSent) * 8 / seconds)
			if ^uint64(0)-sample.ReceiveThroughputBPS < sample.SendThroughputBPS {
				sample.ThroughputBPS = ^uint64(0)
			} else {
				sample.ThroughputBPS = sample.ReceiveThroughputBPS + sample.SendThroughputBPS
			}
			sample.ThroughputValid = true
			sample.SampleInterval = elapsed
		}
	}
	if c.lastSampleAt.IsZero() || at.After(c.lastSampleAt) {
		c.lastSampleAt = at
		c.lastSampleReceived = receivedBytes
		c.lastSampleSent = sentBytes
	}
	c.sampleMu.Unlock()

	c.rttMu.RLock()
	if c.hasRTTSample {
		// RTT is considered stale after three 10-second sampling windows.
		if !c.lastRTTSample.IsZero() && at.Sub(c.lastRTTSample) <= 30*time.Second && !at.Before(c.lastRTTSample) {
			sample.RTT = c.smoothedRTT
			sample.RTTVariation = c.rttVariation
			sample.RTTValid = true
		}
	}
	c.rttMu.RUnlock()

	return sample
}

// MeteredConn counts bytes read from and written to the tunnel connection.
// It can wrap TCP, TLS, DTLS, and smux-compatible net.Conn implementations.
type MeteredConn struct {
	net.Conn
	collector *TelemetryCollector
}

func NewMeteredConn(conn net.Conn, collector *TelemetryCollector) net.Conn {
	if conn == nil || collector == nil {
		return conn
	}
	metered := &MeteredConn{Conn: conn, collector: collector}
	if closeWriter, ok := conn.(interface{ CloseWrite() error }); ok {
		return &meteredCloseWriter{MeteredConn: metered, closeWriter: closeWriter}
	}
	return metered
}

type meteredCloseWriter struct {
	*MeteredConn
	closeWriter interface{ CloseWrite() error }
}

func (c *meteredCloseWriter) CloseWrite() error {
	return c.closeWriter.CloseWrite()
}

func (c *MeteredConn) Read(buffer []byte) (int, error) {
	n, err := c.Conn.Read(buffer)
	if n > 0 {
		c.collector.RecordReceivedBytes(uint64(n))
	}
	return n, err
}

func (c *MeteredConn) Write(buffer []byte) (int, error) {
	n, err := c.Conn.Write(buffer)
	if n > 0 {
		c.collector.RecordSentBytes(uint64(n))
	}
	return n, err
}
