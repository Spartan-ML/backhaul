package runtimecfg

import (
	"io"
	"net"
	"testing"
	"time"
)

type telemetryTestAddr string

func (a telemetryTestAddr) Network() string { return "test" }
func (a telemetryTestAddr) String() string  { return string(a) }

type telemetryTestConn struct {
	net.Conn
	readData       []byte
	written        int
	writeClosed    bool
}

func (c *telemetryTestConn) Read(buffer []byte) (int, error) {
	if len(c.readData) == 0 {
		return 0, io.EOF
	}
	n := copy(buffer, c.readData)
	c.readData = c.readData[n:]
	return n, nil
}

func (c *telemetryTestConn) Write(buffer []byte) (int, error) {
	c.written += len(buffer)
	return len(buffer), nil
}

func (c *telemetryTestConn) CloseWrite() error {
	c.writeClosed = true
	return nil
}

func (c *telemetryTestConn) LocalAddr() net.Addr {
	return telemetryTestAddr("local")
}

func (c *telemetryTestConn) RemoteAddr() net.Addr {
	return telemetryTestAddr("remote")
}

func (c *telemetryTestConn) SetDeadline(time.Time) error      { return nil }
func (c *telemetryTestConn) SetReadDeadline(time.Time) error  { return nil }
func (c *telemetryTestConn) SetWriteDeadline(time.Time) error { return nil }

func TestTelemetryCollectorTracksCountersAndThroughput(t *testing.T) {
	collector := NewTelemetryCollector()
	collector.RecordDialAttempt()
	collector.RecordDialAttempt()
	collector.RecordDialFailure()
	collector.RecordRTTProbeAttempt()
	collector.RecordRTTProbeAttempt()
	collector.RecordRTTProbeFailure()
	collector.SetConnectionDemand(0.7)
	collector.AddActiveConnections(3)
	collector.AddActiveStreams(5)
	collector.SetMultiplexed(true)

	start := time.Unix(100, 0)
	first := collector.Snapshot(start)
	if first.ActiveConnections != 3 || first.ActiveStreams != 5 || !first.Multiplexed || first.ConnectionDemand != 0.7 || !first.DemandValid {
		t.Fatalf("first connection telemetry = %#v", first)
	}
	if first.DialAttempts != 2 || first.DialFailures != 1 {
		t.Fatalf("dial telemetry = attempts %d, failures %d", first.DialAttempts, first.DialFailures)
	}
	if first.RTTProbeAttempts != 2 || first.RTTProbeFailures != 1 {
		t.Fatalf("RTT probe telemetry = attempts %d, failures %d", first.RTTProbeAttempts, first.RTTProbeFailures)
	}
	if first.ThroughputValid {
		t.Fatal("first throughput sample should establish a baseline only")
	}

	collector.RecordReceivedBytes(100)
	collector.RecordSentBytes(50)
	second := collector.Snapshot(start.Add(2 * time.Second))
	if !second.ThroughputValid || second.ThroughputBPS != 600 || second.ReceiveThroughputBPS != 400 || second.SendThroughputBPS != 200 {
		t.Fatalf("throughput sample = aggregate %d bps, receive %d bps, send %d bps (valid=%v); want 600/400/200", second.ThroughputBPS, second.ReceiveThroughputBPS, second.SendThroughputBPS, second.ThroughputValid)
	}
	if second.SampleInterval != 2*time.Second {
		t.Fatalf("sample interval = %s, want 2s", second.SampleInterval)
	}
}

func TestTelemetryCollectorPreservesFractionalConnectionDemand(t *testing.T) {
	collector := NewTelemetryCollector()
	collector.SetConnectionDemand(0.1)

	sample := collector.Snapshot(time.Unix(150, 0))
	if !sample.DemandValid || sample.ConnectionDemand != 0.1 {
		t.Fatalf("connection demand = %v (valid=%v), want 0.1 requests/s", sample.ConnectionDemand, sample.DemandValid)
	}
}

func TestTelemetryCollectorSmoothsAndExpiresRTT(t *testing.T) {
	collector := NewTelemetryCollector()
	start := time.Unix(200, 0)
	collector.RecordRTT(100*time.Millisecond, start)
	collector.RecordRTT(200*time.Millisecond, start.Add(10*time.Second))

	sample := collector.Snapshot(start.Add(20 * time.Second))
	if !sample.RTTValid {
		t.Fatal("recent RTT should be valid")
	}
	if sample.RTT != 112500*time.Microsecond {
		t.Fatalf("smoothed RTT = %s, want 112.5ms", sample.RTT)
	}
	if sample.RTTVariation != 25*time.Millisecond {
		t.Fatalf("RTT variation = %s, want 25ms", sample.RTTVariation)
	}

	stale := collector.Snapshot(start.Add(41 * time.Second))
	if stale.RTTValid {
		t.Fatalf("RTT sample should expire after 30 seconds: %#v", stale)
	}
}

func TestTelemetryCollectorClampsActiveGaugeAtZero(t *testing.T) {
	collector := NewTelemetryCollector()
	collector.AddActiveConnections(1)
	collector.AddActiveConnections(-2)
	if sample := collector.Snapshot(time.Unix(300, 0)); sample.ActiveConnections != 0 {
		t.Fatalf("active connection gauge = %d, want 0", sample.ActiveConnections)
	}
}

func TestMeteredConnCountsBytesAndPreservesCloseWrite(t *testing.T) {
	raw := &telemetryTestConn{readData: []byte("hello")}
	collector := NewTelemetryCollector()
	start := time.Unix(400, 0)
	collector.Snapshot(start)
	conn := NewMeteredConn(raw, collector)

	buffer := make([]byte, 8)
	n, err := conn.Read(buffer)
	if err != nil || string(buffer[:n]) != "hello" {
		t.Fatalf("metered read = %q, err=%v", buffer[:n], err)
	}
	n, err = conn.Write([]byte("abc"))
	if err != nil || n != 3 {
		t.Fatalf("metered write = %d, err=%v", n, err)
	}

	closeWriter, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("metered connection did not preserve CloseWrite")
	}
	if err := closeWriter.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if !raw.writeClosed {
		t.Fatal("CloseWrite was not forwarded to the underlying connection")
	}

	sample := collector.Snapshot(start.Add(time.Second))
	if !sample.ThroughputValid || sample.ThroughputBPS != 64 || sample.ReceiveThroughputBPS != 40 || sample.SendThroughputBPS != 24 {
		t.Fatalf("metered throughput = aggregate %d bps, receive %d bps, send %d bps (valid=%v); want 64/40/24", sample.ThroughputBPS, sample.ReceiveThroughputBPS, sample.SendThroughputBPS, sample.ThroughputValid)
	}
	if sample.BytesReceived != 5 || sample.BytesSent != 3 {
		t.Fatalf("metered byte totals = received %d, sent %d; want 5/3", sample.BytesReceived, sample.BytesSent)
	}
}

func TestTelemetryCollectorExpiresAndClearsPeerHostMetrics(t *testing.T) {
	collector := NewTelemetryCollector()
	start := time.Unix(1200, 0)
	metrics := HostMetrics{
		HostCPUPercent:    88,
		HostCPUValid:      true,
		TCPRetransmitRate: 0.04,
		TCPRetransmitValid: true,
		TCPOutSegments:    100,
	}
	collector.SetPeerHostMetrics(metrics, start)

	fresh := collector.Snapshot(start.Add(PeerHostMetricsTTL))
	if !fresh.PeerHostMetricsValid || fresh.PeerHostMetrics != metrics {
		t.Fatalf("peer metrics at the freshness boundary = %#v (fresh=%v)", fresh.PeerHostMetrics, fresh.PeerHostMetricsValid)
	}
	stale := collector.Snapshot(start.Add(PeerHostMetricsTTL + time.Nanosecond))
	if stale.PeerHostMetricsValid || stale.PeerHostMetrics != (HostMetrics{}) {
		t.Fatalf("stale peer metrics remained visible: %#v", stale)
	}

	collector.ClearPeerHostMetrics()
	cleared := collector.Snapshot(start.Add(time.Minute))
	if cleared.PeerHostMetricsValid || cleared.PeerHostMetrics != (HostMetrics{}) {
		t.Fatalf("cleared peer metrics remained visible: %#v", cleared)
	}
}

