package runtimecfg

import (
	"context"
	"errors"
	"testing"
	"time"
)

func peerTestManager(t *testing.T, pool int, retry, keepAlive, heartbeat time.Duration) *Manager {
	t.Helper()
	policy := DefaultPolicy()
	values := Values{
		PoolTarget:    pool,
		RetryInterval: retry,
		KeepAlive:     keepAlive,
		Heartbeat:     heartbeat,
	}
	manager, err := NewManager(policy, values)
	if err != nil {
		t.Fatal(err)
	}
	return manager
}

func markPeerReadyForTest(t *testing.T, coordinator *PeerCoordinator) {
	t.Helper()
	payload, err := encodePeerMessage(PeerMessage{
		Kind:    "hello-ack",
		Version: PeerProtocolVersionV3,
		ID:      "00000000000000000000000000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(payload); err != nil {
		t.Fatalf("complete peer capability handshake: %v", err)
	}
}

func connectPeerCoordinators(t *testing.T, left, right *Manager) {
	t.Helper()
	leftPeer := left.PeerCoordinator()
	rightPeer := right.PeerCoordinator()
	leftPeer.Attach(func(payload []byte) error { return rightPeer.HandleMessage(payload) })
	rightPeer.Attach(func(payload []byte) error { return leftPeer.HandleMessage(payload) })
	if err := leftPeer.StartHandshake(); err != nil {
		t.Fatalf("start peer capability handshake: %v", err)
	}
}

func TestPeerCoordinatorAppliesSharedValuesAndPreservesLocalValues(t *testing.T) {
	client := peerTestManager(t, 8, 3*time.Second, 30*time.Second, 1*time.Second)
	server := peerTestManager(t, 2, 5*time.Second, 45*time.Second, 30*time.Second)
	connectPeerCoordinators(t, client, server)

	next := client.Snapshot().Values
	next.PoolTarget = 12
	next.RetryInterval = 7 * time.Second
	next.KeepAlive = 60 * time.Second
	next.Heartbeat = 20 * time.Second
	next.SocketReceiveBuffer = 1 << 20
	next.SocketSendBuffer = 2 << 20
	next.MSS = 1400

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.ApplyPeerValues(ctx, next); err != nil {
		t.Fatalf("apply peer values: %v", err)
	}

	clientValues := client.Snapshot().Values
	serverValues := server.Snapshot().Values
	if clientValues != next {
		t.Fatalf("client values = %+v, want %+v", clientValues, next)
	}
	if serverValues.PoolTarget != 2 || serverValues.RetryInterval != 5*time.Second {
		t.Fatalf("peer update overwrote endpoint-local settings: %+v", serverValues)
	}
	if serverValues.KeepAlive != next.KeepAlive ||
		serverValues.Heartbeat != next.Heartbeat ||
		serverValues.SocketReceiveBuffer != next.SocketReceiveBuffer ||
		serverValues.SocketSendBuffer != next.SocketSendBuffer ||
		serverValues.MSS != next.MSS {
		t.Fatalf("shared values were not mirrored to peer: %+v", serverValues)
	}
}

func TestPeerCoordinatorRejectsPeerPolicyWithoutChangingEitherSide(t *testing.T) {
	client := peerTestManager(t, 8, 3*time.Second, 30*time.Second, 1*time.Second)
	policy := DefaultPolicy()
	policy.MinKeepAlive = 10 * time.Second
	policy.MaxKeepAlive = 24 * time.Hour
	server, err := NewManager(policy, Values{
		PoolTarget: 2, RetryInterval: 5 * time.Second,
		KeepAlive: 30 * time.Second, Heartbeat: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	connectPeerCoordinators(t, client, server)

	next := client.Snapshot().Values
	next.KeepAlive = 5 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.ApplyPeerValues(ctx, next); err == nil {
		t.Fatal("expected peer policy rejection")
	}
	if client.Snapshot().Values.KeepAlive != 30*time.Second {
		t.Fatal("client applied values despite peer rejection")
	}
	if server.Snapshot().Values.KeepAlive != 30*time.Second {
		t.Fatal("server changed values after rejecting the update")
	}
}

func TestPeerCoordinatorPreservesAdaptiveLocalChangesDuringApply(t *testing.T) {
	client := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	server := peerTestManager(t, 2, 5*time.Second, 45*time.Second, 30*time.Second)
	clientPeer := client.PeerCoordinator()
	serverPeer := server.PeerCoordinator()

	clientPeer.Attach(func(payload []byte) error {
		return serverPeer.HandleMessage(payload)
	})
	serverPeer.Attach(func(payload []byte) error {
		message, err := decodePeerMessage(payload)
		if err != nil {
			return err
		}
		if message.Kind == "committed" {
			// Simulate a local adaptive-controller update while the peer's
			// commit acknowledgement is in flight.
			local := client.Snapshot().Values
			local.PoolTarget = 9
			local.RetryInterval = 12 * time.Second
			if _, err := client.UpdateValues(local); err != nil {
				return err
			}
		}
		return clientPeer.HandleMessage(payload)
	})
	if err := clientPeer.StartHandshake(); err != nil {
		t.Fatalf("start peer capability handshake: %v", err)
	}

	next := client.Snapshot().Values
	next.KeepAlive = 60 * time.Second
	next.Heartbeat = 15 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.ApplyPeerValues(ctx, next); err != nil {
		t.Fatalf("apply peer values: %v", err)
	}

	clientValues := client.Snapshot().Values
	if clientValues.PoolTarget != 9 || clientValues.RetryInterval != 12*time.Second {
		t.Fatalf("peer commit overwrote adaptive local values: %+v", clientValues)
	}
	if server.Snapshot().Values.KeepAlive != 60*time.Second ||
		server.Snapshot().Values.Heartbeat != 15*time.Second {
		t.Fatalf("peer-shared values were not committed: %+v", server.Snapshot().Values)
	}
}

func TestPeerCoordinatorRetriesLostCapabilityAcknowledgement(t *testing.T) {
	client := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	server := peerTestManager(t, 2, 5*time.Second, 45*time.Second, 30*time.Second)
	clientPeer := client.PeerCoordinator()
	serverPeer := server.PeerCoordinator()
	droppedHelloAck := false

	clientPeer.Attach(func(payload []byte) error {
		return serverPeer.HandleMessage(payload)
	})
	serverPeer.Attach(func(payload []byte) error {
		message, err := decodePeerMessage(payload)
		if err != nil {
			return err
		}
		if message.Kind == "hello-ack" && !droppedHelloAck {
			droppedHelloAck = true
			return nil
		}
		return clientPeer.HandleMessage(payload)
	})
	if err := clientPeer.StartHandshake(); err != nil {
		t.Fatalf("start initial capability handshake: %v", err)
	}
	if clientPeer.Connected() {
		t.Fatal("client became ready despite the dropped acknowledgement")
	}
	if err := clientPeer.StartHandshake(); err != nil {
		t.Fatalf("retry capability handshake: %v", err)
	}

	next := client.Snapshot().Values
	next.KeepAlive = 60 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.ApplyPeerValues(ctx, next); err != nil {
		t.Fatalf("peer update did not recover from the lost capability acknowledgement: %v", err)
	}
	if !clientPeer.Connected() || !serverPeer.Connected() {
		t.Fatal("peer coordinators did not recover capability readiness")
	}
}

func TestPeerCoordinatorRetriesAmbiguousConfirmationWrite(t *testing.T) {
	client := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	server := peerTestManager(t, 2, 5*time.Second, 45*time.Second, 30*time.Second)
	clientPeer := client.PeerCoordinator()
	serverPeer := server.PeerCoordinator()
	var failFinalizedResponse bool

	clientPeer.Attach(func(payload []byte) error {
		return serverPeer.HandleMessage(payload)
	})
	serverPeer.Attach(func(payload []byte) error {
		message, err := decodePeerMessage(payload)
		if err != nil {
			return err
		}
		if err := clientPeer.HandleMessage(payload); err != nil {
			return err
		}
		if message.Kind == "finalized" && !failFinalizedResponse {
			failFinalizedResponse = true
			return errors.New("simulated write error after delivering finalized acknowledgement")
		}
		return nil
	})
	if err := clientPeer.StartHandshake(); err != nil {
		t.Fatalf("start peer capability handshake: %v", err)
	}

	next := client.Snapshot().Values
	next.KeepAlive = 75 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.ApplyPeerValues(ctx, next); err != nil {
		t.Fatalf("peer update should succeed after idempotent confirmation retry: %v", err)
	}
	if client.Snapshot().Values.KeepAlive != 75*time.Second ||
		server.Snapshot().Values.KeepAlive != 75*time.Second {
		t.Fatal("ambiguous confirmation handling split the peer runtime settings")
	}
}

func TestPeerCoordinatorRequiresCapabilityHandshakeBeforeApplying(t *testing.T) {
	left := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	right := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	leftPeer := left.PeerCoordinator()
	rightPeer := right.PeerCoordinator()
	leftPeer.Attach(func(payload []byte) error { return rightPeer.HandleMessage(payload) })
	rightPeer.Attach(func(payload []byte) error { return leftPeer.HandleMessage(payload) })

	if leftPeer.Connected() || rightPeer.Connected() {
		t.Fatal("peer coordinators became ready before capability negotiation")
	}
	if err := leftPeer.StartHandshake(); err != nil {
		t.Fatalf("start capability handshake: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	next := left.Snapshot().Values
	next.KeepAlive = 45 * time.Second
	if err := left.ApplyPeerValues(ctx, next); err != nil {
		t.Fatalf("apply after delayed capability handshake: %v", err)
	}
	if !leftPeer.Connected() || !rightPeer.Connected() {
		t.Fatal("peer coordinators did not become ready after reciprocal capability acknowledgement")
	}
}

func TestPeerCoordinatorRequiresAnAuthenticatedPeerSession(t *testing.T) {
	manager := peerTestManager(t, 8, 3*time.Second, 30*time.Second, 30*time.Second)
	next := manager.Snapshot().Values
	next.KeepAlive = 60 * time.Second
	err := manager.ApplyPeerValues(context.Background(), next)
	if !errors.Is(err, ErrPeerUnavailable) {
		t.Fatalf("error = %v, want %v", err, ErrPeerUnavailable)
	}
	if manager.Snapshot().Values.KeepAlive != 30*time.Second {
		t.Fatal("values changed without a peer session")
	}
}

func TestPeerCoordinatorRollbackPreservesLocalChanges(t *testing.T) {
	manager := peerTestManager(t, 2, 5*time.Second, 30*time.Second, 30*time.Second)
	coordinator := manager.PeerCoordinator()
	coordinator.AttachWithCapabilities(func([]byte) error { return nil }, PeerCapabilities{ProtocolVersion: PeerProtocolVersionV3})
	markPeerReadyForTest(t, coordinator)

	id := "abcdef0123456789abcdef0123456789"
	before := manager.Snapshot().Values
	proposed := peerValues(before)
	proposed.KeepAlive = int64(90 * time.Second)
	prepare, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "prepare", ID: id, Values: proposed})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(prepare); err != nil {
		t.Fatalf("prepare: %v", err)
	}

	// A local adaptive-controller update between prepare and commit must not
	// invalidate shared values or be overwritten by the peer commit.
	local := manager.Snapshot().Values
	local.PoolTarget = 8
	local.RetryInterval = 9 * time.Second
	if _, err := manager.UpdateValues(local); err != nil {
		t.Fatal(err)
	}
	commit, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "commit", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(commit); err != nil {
		t.Fatalf("commit: %v", err)
	}
	committed := manager.Snapshot().Values
	if committed.KeepAlive != 90*time.Second || committed.PoolTarget != 8 || committed.RetryInterval != 9*time.Second {
		t.Fatalf("commit did not preserve local values: %+v", committed)
	}

	// A later local change must also survive a peer abort.
	local = manager.Snapshot().Values
	local.PoolTarget = 12
	local.RetryInterval = 11 * time.Second
	if _, err := manager.UpdateValues(local); err != nil {
		t.Fatal(err)
	}
	abort, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "abort", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(abort); err != nil {
		t.Fatalf("abort: %v", err)
	}
	rolledBack := manager.Snapshot().Values
	if rolledBack.KeepAlive != before.KeepAlive || rolledBack.PoolTarget != 12 || rolledBack.RetryInterval != 11*time.Second {
		t.Fatalf("rollback did not restore shared values while preserving local updates: %+v", rolledBack)
	}
}

func TestPeerCoordinatorDisconnectRollsBackProvisionalCommit(t *testing.T) {
	manager := peerTestManager(t, 2, 5*time.Second, 30*time.Second, 30*time.Second)
	coordinator := manager.PeerCoordinator()
	detach := coordinator.AttachWithCapabilities(func([]byte) error { return nil }, PeerCapabilities{ProtocolVersion: PeerProtocolVersionV3})
	markPeerReadyForTest(t, coordinator)

	before := manager.Snapshot().Values
	next := peerValues(before)
	next.KeepAlive = int64(90 * time.Second)
	id := "1123456789abcdef0123456789abcdef"

	prepare, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "prepare", ID: id, Values: next})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(prepare); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	commit, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "commit", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(commit); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if manager.Snapshot().Values.KeepAlive != 90*time.Second {
		t.Fatal("provisional commit was not applied")
	}

	detach()
	if manager.Snapshot().Values != before {
		t.Fatalf("disconnect did not rollback provisional values: %+v", manager.Snapshot().Values)
	}
}

func TestPeerCoordinatorAbortRollsBackProvisionalCommit(t *testing.T) {
	manager := peerTestManager(t, 2, 5*time.Second, 30*time.Second, 30*time.Second)
	coordinator := manager.PeerCoordinator()
	coordinator.AttachWithCapabilities(func([]byte) error { return nil }, PeerCapabilities{ProtocolVersion: PeerProtocolVersionV3})
	markPeerReadyForTest(t, coordinator)

	id := "0123456789abcdef0123456789abcdef"
	before := manager.Snapshot().Values
	next := peerValues(before)
	next.KeepAlive = int64(90 * time.Second)
	prepare, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "prepare", ID: id, Values: next})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(prepare); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	commit, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "commit", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(commit); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if manager.Snapshot().Values.KeepAlive != 90*time.Second {
		t.Fatal("provisional commit was not applied")
	}
	abort, err := encodePeerMessage(PeerMessage{Version: PeerProtocolVersionV3, Kind: "abort", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessage(abort); err != nil {
		t.Fatalf("abort: %v", err)
	}
	if manager.Snapshot().Values != before {
		t.Fatalf("rollback values = %+v, want %+v", manager.Snapshot().Values, before)
	}
}

func TestPeerCoordinatorNegotiatesMUXCapacityWithProtocolV2(t *testing.T) {
	client := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	server := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	clientPeer := client.PeerCoordinator()
	serverPeer := server.PeerCoordinator()

	detachClient := clientPeer.AttachWithCapabilities(
		func(payload []byte) error { return serverPeer.HandleMessage(payload) },
		PeerCapabilities{ProtocolVersion: PeerProtocolVersionV2},
	)
	serverPeer.AttachWithCapabilities(
		func(payload []byte) error { return clientPeer.HandleMessage(payload) },
		PeerCapabilities{ProtocolVersion: PeerProtocolVersionV2, MuxCapacity: 12},
	)
	if err := clientPeer.StartHandshake(); err != nil {
		t.Fatalf("start protocol v2 handshake: %v", err)
	}

	if !clientPeer.Connected() || !serverPeer.Connected() {
		t.Fatal("protocol v2 handshake did not establish peer readiness")
	}
	if got := clientPeer.PeerMuxCapacity(); got != 12 {
		t.Fatalf("negotiated peer MUX capacity = %d, want 12", got)
	}
	if got := client.Telemetry().Snapshot(time.Now()).PeerMuxCapacity; got != 12 {
		t.Fatalf("telemetry peer MUX capacity = %d, want 12", got)
	}
	next := client.Snapshot().Values
	next.KeepAlive = 60 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.ApplyPeerValues(ctx, next); err != nil {
		t.Fatalf("apply runtime update over protocol v2: %v", err)
	}
	if client.Snapshot().Values.KeepAlive != 60*time.Second || server.Snapshot().Values.KeepAlive != 60*time.Second {
		t.Fatal("protocol v2 runtime transaction did not update both peers")
	}

	if got := serverPeer.PeerMuxCapacity(); got != 0 {
		t.Fatalf("server unexpectedly learned a client MUX capacity: %d", got)
	}
	detachClient()
	if got := clientPeer.PeerMuxCapacity(); got != 0 {
		t.Fatalf("client retained peer MUX capacity after disconnect: %d", got)
	}
	if got := client.Telemetry().Snapshot(time.Now()).PeerMuxCapacity; got != 0 {
		t.Fatalf("telemetry retained peer MUX capacity after disconnect: %d", got)
	}
}

func TestPeerCoordinatorProtocolV1DoesNotInventMUXCapacity(t *testing.T) {
	client := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	server := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	connectPeerCoordinators(t, client, server)

	if got := client.PeerCoordinator().PeerMuxCapacity(); got != 0 {
		t.Fatalf("protocol v1 peer capacity = %d, want unknown (zero)", got)
	}
	if got := client.Telemetry().Snapshot(time.Now()).PeerMuxCapacity; got != 0 {
		t.Fatalf("protocol v1 telemetry capacity = %d, want unknown (zero)", got)
	}
}

func TestDecodePeerMessageRejectsInvalidMuxCapacity(t *testing.T) {
	payload := []byte(`{"version":2,"kind":"hello-ack","id":"00000000000000000000000000000000","mux_capacity":65}`)
	if _, err := decodePeerMessage(payload); err == nil {
		t.Fatal("expected decoder to reject an out-of-range MUX capacity")
	}
}

func TestPeerCoordinatorProtocolV3PublishesAndClearsRemoteHostMetrics(t *testing.T) {
	client := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	server := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	clientPeer := client.PeerCoordinator()
	serverPeer := server.PeerCoordinator()

	detachClient := clientPeer.AttachWithCapabilities(
		func(payload []byte) error { return serverPeer.HandleMessage(payload) },
		PeerCapabilities{ProtocolVersion: PeerProtocolVersionV3},
	)
	detachServer := serverPeer.AttachWithCapabilities(
		func(payload []byte) error { return clientPeer.HandleMessage(payload) },
		PeerCapabilities{ProtocolVersion: PeerProtocolVersionV3, MuxCapacity: 12},
	)
	defer detachServer()

	if err := clientPeer.StartHandshake(); err != nil {
		t.Fatalf("start protocol v3 handshake: %v", err)
	}
	if !clientPeer.Connected() || !serverPeer.Connected() {
		t.Fatal("protocol v3 handshake did not establish both peer sessions")
	}
	if got := clientPeer.PeerMuxCapacity(); got != 12 {
		t.Fatalf("protocol v3 MUX capacity = %d, want 12", got)
	}

	metrics := HostMetrics{
		HostCPUPercent:        91,
		HostCPUValid:          true,
		HostMemoryUsedPercent: 84,
		HostMemoryValid:       true,
		TCPRetransmitRate:     0.08,
		TCPRetransmitValid:    true,
		TCPOutSegments:        100,
		InterfaceDropRate:     0.02,
		InterfaceDropValid:    true,
		InterfacePackets:      200,
	}
	if err := serverPeer.PublishHostMetrics(metrics); err != nil {
		t.Fatalf("publish peer host metrics: %v", err)
	}
	sample := client.Telemetry().Snapshot(time.Now())
	if !sample.PeerHostMetricsValid || sample.PeerHostMetrics != metrics {
		t.Fatalf("received peer host metrics = %#v (fresh=%v), want %#v", sample.PeerHostMetrics, sample.PeerHostMetricsValid, metrics)
	}

	detachClient()
	afterDisconnect := client.Telemetry().Snapshot(time.Now())
	if afterDisconnect.PeerHostMetricsValid || afterDisconnect.PeerHostMetrics != (HostMetrics{}) {
		t.Fatalf("peer host metrics survived disconnect: %#v", afterDisconnect)
	}
}

func TestPeerProtocolV2RejectsHostMetricsExtension(t *testing.T) {
	metrics := &HostMetrics{HostCPUPercent: 50, HostCPUValid: true}
	if _, err := encodePeerMessage(PeerMessage{
		Version:     PeerProtocolVersionV2,
		Kind:        "host-metrics",
		ID:          peerHostMetricsMessageID,
		HostMetrics: metrics,
	}); err == nil {
		t.Fatal("protocol v2 unexpectedly accepted the v3 host metrics extension")
	}
}

func TestPeerProtocolV3RejectsInvalidHostMetrics(t *testing.T) {
	metrics := &HostMetrics{HostCPUPercent: 101, HostCPUValid: true}
	if _, err := encodePeerMessage(PeerMessage{
		Version:     PeerProtocolVersionV3,
		Kind:        "host-metrics",
		ID:          peerHostMetricsMessageID,
		HostMetrics: metrics,
	}); err == nil {
		t.Fatal("protocol v3 accepted an out-of-range host CPU metric")
	}
}

func TestPeerCoordinatorRejectsMessagesFromReplacedControlSession(t *testing.T) {
	manager := peerTestManager(t, 4, 3*time.Second, 30*time.Second, 30*time.Second)
	coordinator := manager.PeerCoordinator()
	oldSession, detachOld := coordinator.AttachWithCapabilitiesSession(
		func([]byte) error { return nil },
		PeerCapabilities{ProtocolVersion: PeerProtocolVersionV3},
	)
	newSession, detachNew := coordinator.AttachWithCapabilitiesSession(
		func([]byte) error { return nil },
		PeerCapabilities{ProtocolVersion: PeerProtocolVersionV3},
	)
	defer detachOld()
	defer detachNew()

	helloAck, err := encodePeerMessage(PeerMessage{
		Kind:    "hello-ack",
		Version: PeerProtocolVersionV3,
		ID:      "00000000000000000000000000000000",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.HandleMessageForSession(helloAck, oldSession); !errors.Is(err, ErrPeerUnavailable) {
		t.Fatalf("stale session message error = %v, want ErrPeerUnavailable", err)
	}
	if coordinator.Connected() {
		t.Fatal("stale hello acknowledgement marked the replacement session ready")
	}
	if err := coordinator.StartHandshakeForSession(oldSession); !errors.Is(err, ErrPeerUnavailable) {
		t.Fatalf("stale session handshake error = %v, want ErrPeerUnavailable", err)
	}
	if err := coordinator.StartHandshakeForSession(newSession); err != nil {
		t.Fatalf("current session handshake rejected: %v", err)
	}
	if err := coordinator.HandleMessageForSession(helloAck, newSession); err != nil {
		t.Fatalf("current session hello acknowledgement rejected: %v", err)
	}
	if !coordinator.Connected() {
		t.Fatal("current session did not become ready")
	}

	// Detaching the old session must not detach the replacement.
	detachOld()
	if !coordinator.Connected() {
		t.Fatal("stale session detach disconnected the replacement")
	}
}
