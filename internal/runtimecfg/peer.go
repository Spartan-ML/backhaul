package runtimecfg

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	PeerProtocolVersion      = 1
	PeerProtocolVersionV2    = 2
	PeerProtocolVersionV3    = 3
	PeerOperationTimeout     = 4 * time.Second
	peerTransactionTimeout   = 30 * time.Second
	maxPeerTransactions      = 1
	peerHostMetricsMessageID = "00000000000000000000000000000000"
)

var (
	ErrPeerUnavailable       = errors.New("authenticated peer control channel is unavailable")
	ErrPeerTimeout           = errors.New("peer runtime update timed out")
	ErrPeerCommitUnconfirmed = errors.New("peer runtime update could not be confirmed")
)

type PeerValues struct {
	KeepAlive           int64 `json:"keep_alive_ns"`
	Heartbeat           int64 `json:"heartbeat_ns"`
	SocketReceiveBuffer int   `json:"socket_receive_buffer"`
	SocketSendBuffer    int   `json:"socket_send_buffer"`
	MSS                 int   `json:"mss"`
}

// PeerCapabilities are advertised on the already authenticated control channel.
// MuxCapacity is zero for peers that do not serve multiplexed sessions.
type PeerCapabilities struct {
	ProtocolVersion int
	MuxCapacity     int
}

type PeerMessage struct {
	Version     int          `json:"version"`
	Kind        string       `json:"kind"`
	ID          string       `json:"id"`
	Values      PeerValues   `json:"values,omitempty"`
	MuxCapacity int          `json:"mux_capacity,omitempty"`
	HostMetrics *HostMetrics `json:"host_metrics,omitempty"`
	Error       string       `json:"error,omitempty"`
}

type peerTransaction struct {
	previous        Values
	next            Values
	committed       bool
	timerGeneration uint64
	timer           *time.Timer
}

type PeerCoordinator struct {
	manager          *Manager
	mu               sync.Mutex
	messageMu        sync.RWMutex
	send             func([]byte) error
	ready            bool
	readyCh          chan struct{}
	session          uint64
	protocolVersion  int
	localMuxCapacity int
	peerMuxCapacity  int
	waiting          map[string]chan PeerMessage
	inbound          map[string]*peerTransaction
	done             map[string]string
	doneIDs          []string
}

func newPeerCoordinator(manager *Manager) *PeerCoordinator {
	return &PeerCoordinator{
		manager:         manager,
		protocolVersion: PeerProtocolVersion,
		waiting:         make(map[string]chan PeerMessage),
		inbound:         make(map[string]*peerTransaction),
		done:            make(map[string]string),
	}
}

func (c *PeerCoordinator) abortInboundLocked() {
	for id, transaction := range c.inbound {
		if transaction.committed {
			if err := rollbackSharedValues(c.manager, transaction.previous, transaction.next); err != nil {
				c.scheduleExpiryLocked(id, transaction)
				continue
			}
		}
		if transaction.timer != nil {
			transaction.timer.Stop()
		}
		delete(c.inbound, id)
		c.rememberDoneLocked(id, "aborted")
	}
}

func (c *PeerCoordinator) failWaitingLocked(reason string) {
	for id, responses := range c.waiting {
		select {
		case responses <- PeerMessage{Kind: "rejected", ID: id, Error: reason}:
		default:
		}
	}
}

// Attach binds peer coordination to the already authenticated control channel.
// The returned function detaches only the session it was created for.
func (c *PeerCoordinator) Attach(send func([]byte) error) func() {
	return c.AttachWithCapabilities(send, PeerCapabilities{ProtocolVersion: PeerProtocolVersion})
}

// AttachWithCapabilities binds peer coordination to an authenticated control
// channel and the local protocol/capacity advertised to the remote endpoint.
// The returned function detaches only the session it was created for.
func (c *PeerCoordinator) AttachWithCapabilities(send func([]byte) error, capabilities PeerCapabilities) func() {
	_, detach := c.AttachWithCapabilitiesSession(send, capabilities)
	return detach
}

// AttachWithCapabilitiesSession returns the generation assigned to this control
// session. Inbound messages must present that generation before they are applied.
func (c *PeerCoordinator) AttachWithCapabilitiesSession(send func([]byte) error, capabilities PeerCapabilities) (uint64, func()) {
	if c == nil || send == nil {
		return 0, func() {}
	}
	if capabilities.ProtocolVersion != PeerProtocolVersionV2 && capabilities.ProtocolVersion != PeerProtocolVersionV3 {
		capabilities.ProtocolVersion = PeerProtocolVersion
	}
	if capabilities.MuxCapacity < 0 || capabilities.MuxCapacity > MaxPeerMuxCapacity {
		capabilities.MuxCapacity = 0
	}
	if capabilities.ProtocolVersion < PeerProtocolVersionV2 {
		capabilities.MuxCapacity = 0
	}
	c.messageMu.Lock()
	defer c.messageMu.Unlock()
	c.manager.Telemetry().SetPeerMuxCapacity(0)
	c.manager.Telemetry().ClearPeerHostMetrics()
	c.mu.Lock()
	c.failWaitingLocked("peer control channel changed")
	c.abortInboundLocked()
	if c.readyCh != nil {
		close(c.readyCh)
	}
	c.session++
	session := c.session
	c.send = send
	c.ready = false
	c.protocolVersion = capabilities.ProtocolVersion
	c.localMuxCapacity = capabilities.MuxCapacity
	c.peerMuxCapacity = 0
	c.readyCh = make(chan struct{})
	c.mu.Unlock()
	return session, func() {
		detached := false
		c.messageMu.Lock()
		defer c.messageMu.Unlock()
		c.mu.Lock()
		if c.session == session {
			c.failWaitingLocked("peer control channel disconnected")
			c.abortInboundLocked()
			c.send = nil
			c.ready = false
			c.peerMuxCapacity = 0
			if c.readyCh != nil {
				close(c.readyCh)
				c.readyCh = nil
			}
			detached = true
		}
		c.mu.Unlock()
		if detached {
			c.manager.Telemetry().SetPeerMuxCapacity(0)
			c.manager.Telemetry().ClearPeerHostMetrics()
		}
	}
}

func (c *PeerCoordinator) PeerMuxCapacity() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.ready {
		return 0
	}
	return c.peerMuxCapacity
}

// PublishHostMetrics sends a host snapshot to the authenticated peer. Only
// protocol-v3 sessions carry this message; older peers remain unaffected.
func (c *PeerCoordinator) PublishHostMetrics(metrics HostMetrics) error {
	if c == nil || c.manager == nil {
		return ErrPeerUnavailable
	}
	if err := validateHostMetrics(metrics); err != nil {
		return err
	}
	c.mu.Lock()
	if c.send == nil || !c.ready || c.protocolVersion < PeerProtocolVersionV3 {
		c.mu.Unlock()
		return ErrPeerUnavailable
	}
	session := c.session
	c.mu.Unlock()
	return c.sendMessageForSession(PeerMessage{
		Kind:        "host-metrics",
		ID:          peerHostMetricsMessageID,
		HostMetrics: &metrics,
	}, session)
}

func (c *PeerCoordinator) Connected() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.send != nil && c.ready
}

func (c *PeerCoordinator) waitReady(ctx context.Context) error {
	waitCtx, cancel := context.WithTimeout(ctx, PeerOperationTimeout)
	defer cancel()

	for {
		c.mu.Lock()
		if c.send == nil {
			c.mu.Unlock()
			return ErrPeerUnavailable
		}
		if c.ready {
			c.mu.Unlock()
			return nil
		}
		readyCh := c.readyCh
		c.mu.Unlock()
		if readyCh == nil {
			return ErrPeerUnavailable
		}

		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrPeerUnavailable
		case <-readyCh:
			// Re-check the current session and readiness under the lock.
		}
	}
}

func (c *PeerCoordinator) markReadyLocked() {
	if c.ready {
		return
	}
	c.ready = true
	if c.readyCh != nil {
		close(c.readyCh)
		c.readyCh = nil
	}
}

// StartHandshake advertises peer protocol support over the authenticated
// control channel. Updates remain disabled until the remote endpoint replies.
func (c *PeerCoordinator) StartHandshake() error {
	if c == nil {
		return ErrPeerUnavailable
	}
	c.mu.Lock()
	session := c.session
	c.mu.Unlock()
	return c.StartHandshakeForSession(session)
}

// StartHandshakeForSession prevents a delayed handler from initiating a
// capability handshake on a replacement control connection.
func (c *PeerCoordinator) StartHandshakeForSession(session uint64) error {
	if c == nil {
		return ErrPeerUnavailable
	}
	return c.sendMessageForSession(PeerMessage{
		Kind: "hello",
		ID:   "00000000000000000000000000000000",
	}, session)
}

func peerValues(values Values) PeerValues {
	return PeerValues{
		KeepAlive:           int64(values.KeepAlive),
		Heartbeat:           int64(values.Heartbeat),
		SocketReceiveBuffer: values.SocketReceiveBuffer,
		SocketSendBuffer:    values.SocketSendBuffer,
		MSS:                 values.MSS,
	}
}

func mergePeerValues(values Values, peer PeerValues) Values {
	values.KeepAlive = time.Duration(peer.KeepAlive)
	values.Heartbeat = time.Duration(peer.Heartbeat)
	values.SocketReceiveBuffer = peer.SocketReceiveBuffer
	values.SocketSendBuffer = peer.SocketSendBuffer
	values.MSS = peer.MSS
	return values
}

func encodePeerMessage(message PeerMessage) ([]byte, error) {
	if message.Version == 0 {
		message.Version = PeerProtocolVersion
	}
	if message.Version != PeerProtocolVersion && message.Version != PeerProtocolVersionV2 && message.Version != PeerProtocolVersionV3 {
		return nil, fmt.Errorf("unsupported peer runtime protocol version %d", message.Version)
	}
	if message.MuxCapacity < 0 || message.MuxCapacity > MaxPeerMuxCapacity || (message.Version == PeerProtocolVersion && message.MuxCapacity != 0) {
		return nil, fmt.Errorf("peer runtime message has an invalid MUX capacity")
	}
	if err := validatePeerMessageHostMetrics(message); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("encode peer runtime message: %w", err)
	}
	if len(payload) == 0 || len(payload) > 16*1024 {
		return nil, fmt.Errorf("peer runtime message exceeds the 16 KiB limit")
	}
	return payload, nil
}

func decodePeerMessage(payload []byte) (PeerMessage, error) {
	if len(payload) == 0 || len(payload) > 16*1024 {
		return PeerMessage{}, fmt.Errorf("peer runtime message has an invalid size")
	}
	var message PeerMessage
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&message); err != nil {
		return PeerMessage{}, fmt.Errorf("decode peer runtime message: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return PeerMessage{}, fmt.Errorf("peer runtime message contains trailing data")
	}
	if message.Version != PeerProtocolVersion && message.Version != PeerProtocolVersionV2 && message.Version != PeerProtocolVersionV3 {
		return PeerMessage{}, fmt.Errorf("unsupported peer runtime protocol version %d", message.Version)
	}
	if message.MuxCapacity < 0 || message.MuxCapacity > MaxPeerMuxCapacity || (message.Version == PeerProtocolVersion && message.MuxCapacity != 0) {
		return PeerMessage{}, fmt.Errorf("peer runtime message has an invalid MUX capacity")
	}
	if err := validatePeerMessageHostMetrics(message); err != nil {
		return PeerMessage{}, err
	}
	if len(message.ID) != 32 {
		return PeerMessage{}, fmt.Errorf("peer runtime message has an invalid transaction ID")
	}
	if _, err := hex.DecodeString(message.ID); err != nil {
		return PeerMessage{}, fmt.Errorf("peer runtime message has a malformed transaction ID")
	}
	return message, nil
}

func validatePeerMessageHostMetrics(message PeerMessage) error {
	if message.Version < PeerProtocolVersionV3 && message.HostMetrics != nil {
		return fmt.Errorf("peer runtime host metrics require protocol v3")
	}
	if message.HostMetrics == nil {
		if message.Kind == "host-metrics" {
			return fmt.Errorf("peer host metrics message has no metrics")
		}
		return nil
	}
	if message.Kind != "host-metrics" || message.ID != peerHostMetricsMessageID {
		return fmt.Errorf("peer host metrics are only valid in the host-metrics message")
	}
	return validateHostMetrics(*message.HostMetrics)
}

func validateHostMetrics(metrics HostMetrics) error {
	if metrics.HostCPUValid && !finitePercent(metrics.HostCPUPercent) {
		return fmt.Errorf("peer host CPU metric is invalid")
	}
	if !metrics.HostCPUValid && metrics.HostCPUPercent != 0 {
		return fmt.Errorf("peer host CPU metric has a value without validity")
	}
	if metrics.HostMemoryValid && !finitePercent(metrics.HostMemoryUsedPercent) {
		return fmt.Errorf("peer host memory metric is invalid")
	}
	if !metrics.HostMemoryValid && metrics.HostMemoryUsedPercent != 0 {
		return fmt.Errorf("peer host memory metric has a value without validity")
	}
	if metrics.TCPRetransmitValid && (!finiteNonNegative(metrics.TCPRetransmitRate) || metrics.TCPOutSegments == 0) {
		return fmt.Errorf("peer TCP retransmission metric is invalid")
	}
	if !metrics.TCPRetransmitValid && (metrics.TCPRetransmitRate != 0 || metrics.TCPOutSegments != 0) {
		return fmt.Errorf("peer TCP retransmission metric has a value without validity")
	}
	if metrics.InterfaceDropValid && (!finiteNonNegative(metrics.InterfaceDropRate) || metrics.InterfacePackets == 0) {
		return fmt.Errorf("peer interface-drop metric is invalid")
	}
	if !metrics.InterfaceDropValid && (metrics.InterfaceDropRate != 0 || metrics.InterfacePackets != 0) {
		return fmt.Errorf("peer interface-drop metric has a value without validity")
	}
	return nil
}

func newPeerTransactionID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("generate peer runtime transaction ID: %w", err)
	}
	return hex.EncodeToString(id[:]), nil
}

func samePeerValues(left, right Values) bool {
	return left.KeepAlive == right.KeepAlive &&
		left.Heartbeat == right.Heartbeat &&
		left.SocketReceiveBuffer == right.SocketReceiveBuffer &&
		left.SocketSendBuffer == right.SocketSendBuffer &&
		left.MSS == right.MSS
}

func rollbackSharedValues(manager *Manager, previous, applied Values) error {
	for attempt := 0; attempt < 8; attempt++ {
		current := manager.Snapshot()
		next := current.Values
		if next.KeepAlive == applied.KeepAlive {
			next.KeepAlive = previous.KeepAlive
		}
		if next.Heartbeat == applied.Heartbeat {
			next.Heartbeat = previous.Heartbeat
		}
		if next.SocketReceiveBuffer == applied.SocketReceiveBuffer {
			next.SocketReceiveBuffer = previous.SocketReceiveBuffer
		}
		if next.SocketSendBuffer == applied.SocketSendBuffer {
			next.SocketSendBuffer = previous.SocketSendBuffer
		}
		if next.MSS == applied.MSS {
			next.MSS = previous.MSS
		}
		if next == current.Values {
			return nil
		}
		if _, err := manager.UpdateValuesAtRevision(current.Revision, next); err != nil {
			if errors.Is(err, ErrRevisionConflict) {
				continue
			}
			return err
		}
		return nil
	}
	return ErrRevisionConflict
}

func (c *PeerCoordinator) sendMessage(message PeerMessage) error {
	c.mu.Lock()
	send := c.send
	version := c.protocolVersion
	c.mu.Unlock()
	if send == nil {
		return ErrPeerUnavailable
	}
	message.Version = version
	payload, err := encodePeerMessage(message)
	if err != nil {
		return err
	}
	if err := send(payload); err != nil {
		return fmt.Errorf("send peer runtime message: %w", err)
	}
	return nil
}

func (c *PeerCoordinator) sendMessageForSession(message PeerMessage, session uint64) error {
	c.mu.Lock()
	if c.session != session || c.send == nil {
		c.mu.Unlock()
		return ErrPeerUnavailable
	}
	send := c.send
	version := c.protocolVersion
	c.mu.Unlock()
	message.Version = version
	payload, err := encodePeerMessage(message)
	if err != nil {
		return err
	}
	if err := send(payload); err != nil {
		return fmt.Errorf("send peer runtime message: %w", err)
	}
	return nil
}

func (c *PeerCoordinator) waitResponse(ctx context.Context, responses <-chan PeerMessage, expected string) error {
	timer := time.NewTimer(PeerOperationTimeout)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return ErrPeerTimeout
		case response := <-responses:
			switch response.Kind {
			case "rejected":
				if response.Error == "" {
					return errors.New("peer rejected runtime update")
				}
				return fmt.Errorf("peer rejected runtime update: %s", response.Error)
			case expected:
				return nil
			default:
				// Ignore a duplicate or out-of-order response for another phase.
			}
		}
	}
}

// Apply coordinates an authenticated peer update before committing the local
// runtime values. Only peer-shared socket/heartbeat settings are mirrored;
// pool and retry values remain endpoint-local.
func (c *PeerCoordinator) Apply(ctx context.Context, values Values) error {
	if c == nil || c.manager == nil {
		return ErrPeerUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, PeerOperationTimeout*6)
	defer cancel()

	if err := c.waitReady(ctx); err != nil {
		return err
	}
	if err := c.manager.ValidateValues(values); err != nil {
		return err
	}
	before := c.manager.Snapshot()
	id, err := newPeerTransactionID()
	if err != nil {
		return err
	}
	responses := make(chan PeerMessage, 4)

	c.mu.Lock()
	if c.send == nil || !c.ready {
		c.mu.Unlock()
		return ErrPeerUnavailable
	}
	if len(c.waiting) != 0 {
		c.mu.Unlock()
		return errors.New("another peer runtime update is already in progress")
	}
	session := c.session
	c.waiting[id] = responses
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiting, id)
		c.mu.Unlock()
	}()

	abort := func() {
		_ = c.sendMessageForSession(PeerMessage{Kind: "abort", ID: id}, session)
	}
	if err := c.sendMessageForSession(PeerMessage{Kind: "prepare", ID: id, Values: peerValues(values)}, session); err != nil {
		return err
	}
	if err := c.waitResponse(ctx, responses, "prepared"); err != nil {
		abort()
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrPeerTimeout) {
			return ErrPeerTimeout
		}
		return err
	}

	if err := c.sendMessageForSession(PeerMessage{Kind: "commit", ID: id}, session); err != nil {
		abort()
		return err
	}
	if err := c.waitResponse(ctx, responses, "committed"); err != nil {
		abort()
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrPeerTimeout) {
			return ErrPeerTimeout
		}
		return err
	}

	current := c.manager.Snapshot()
	if !samePeerValues(current.Values, before.Values) {
		abort()
		return errors.New("local peer-shared runtime settings changed while the peer update was pending")
	}

	// Pool and retry values are endpoint-local. Preserve any newer values the
	// adaptive controller produced while the peer transaction was in flight.
	nextValues := values
	if current.Values.PoolTarget != before.Values.PoolTarget {
		nextValues.PoolTarget = current.Values.PoolTarget
	}
	if current.Values.RetryInterval != before.Values.RetryInterval {
		nextValues.RetryInterval = current.Values.RetryInterval
	}
	_, err = c.manager.UpdateValuesAtRevision(current.Revision, nextValues)
	if err != nil {
		abort()
		return fmt.Errorf("local runtime values changed while peer update was pending: %w", err)
	}
	confirmMessage := PeerMessage{Kind: "confirm", ID: id}
	if err := c.sendMessageForSession(confirmMessage, session); err != nil {
		// A write error cannot prove the peer did not receive the full frame.
		// Retrying the same transaction is safe; rolling back here could split
		// the two endpoints if the peer already finalized the first confirm.
		if retryErr := c.sendMessageForSession(confirmMessage, session); retryErr != nil {
			if waitErr := c.waitResponse(ctx, responses, "finalized"); waitErr == nil {
				return nil
			}
			return fmt.Errorf("%w: confirmation write failed: %v; retry failed: %v", ErrPeerCommitUnconfirmed, err, retryErr)
		}
	}
	if err := c.waitResponse(ctx, responses, "finalized"); err != nil {
		// Confirmation may have reached the peer even when its response was
		// lost. Retry idempotently; do not overwrite concurrent local changes
		// or guess whether the remote side committed after an ambiguous timeout.
		retryErr := c.sendMessageForSession(confirmMessage, session)
		if retryErr == nil {
			if retryErr = c.waitResponse(ctx, responses, "finalized"); retryErr == nil {
				return nil
			}
		} else if waitErr := c.waitResponse(ctx, responses, "finalized"); waitErr == nil {
			return nil
		}
		return fmt.Errorf("%w: %v", ErrPeerCommitUnconfirmed, err)
	}
	return nil
}

// HandleMessage processes a peer message received on an authenticated control
// channel. It is called by the transport's serialized control-message loop.
func (c *PeerCoordinator) HandleMessage(payload []byte) error {
	if c == nil {
		return ErrPeerUnavailable
	}
	c.mu.Lock()
	session := c.session
	c.mu.Unlock()
	return c.HandleMessageForSession(payload, session)
}

// HandleMessageForSession serializes inbound processing with session replacement,
// rejecting frames queued by an obsolete control connection.
func (c *PeerCoordinator) HandleMessageForSession(payload []byte, session uint64) error {
	if c == nil || c.manager == nil {
		return ErrPeerUnavailable
	}
	c.messageMu.RLock()
	defer c.messageMu.RUnlock()
	c.mu.Lock()
	current := c.session == session && c.send != nil
	c.mu.Unlock()
	if !current {
		return ErrPeerUnavailable
	}
	message, err := decodePeerMessage(payload)
	if err != nil {
		return err
	}
	c.mu.Lock()
	version := c.protocolVersion
	c.mu.Unlock()
	if message.Version != version {
		return fmt.Errorf("peer runtime protocol version mismatch: local=%d remote=%d", version, message.Version)
	}

	if message.Kind != "hello" && message.Kind != "hello-ack" {
		c.mu.Lock()
		ready := c.send != nil && c.ready
		c.mu.Unlock()
		if !ready {
			return ErrPeerUnavailable
		}
	}

	switch message.Kind {
	case "hello":
		c.mu.Lock()
		connected := c.send != nil
		session := c.session
		c.mu.Unlock()
		if !connected {
			return ErrPeerUnavailable
		}
		c.mu.Lock()
		version := c.protocolVersion
		muxCapacity := c.localMuxCapacity
		c.mu.Unlock()
		helloAck := PeerMessage{Kind: "hello-ack", ID: message.ID}
		if version >= PeerProtocolVersionV2 {
			helloAck.MuxCapacity = muxCapacity
		}
		if err := c.sendMessageForSession(helloAck, session); err != nil {
			return err
		}
		c.mu.Lock()
		if c.session == session && c.send != nil {
			c.markReadyLocked()
		}
		c.mu.Unlock()
		return nil
	case "hello-ack":
		c.mu.Lock()
		if c.send == nil {
			c.mu.Unlock()
			return ErrPeerUnavailable
		}
		c.peerMuxCapacity = message.MuxCapacity
		c.markReadyLocked()
		peerMuxCapacity := c.peerMuxCapacity
		c.mu.Unlock()
		c.manager.Telemetry().SetPeerMuxCapacity(peerMuxCapacity)
		return nil

	case "prepared", "committed", "finalized", "aborted", "rejected":
		c.mu.Lock()
		responses := c.waiting[message.ID]
		c.mu.Unlock()
		if responses != nil {
			select {
			case responses <- message:
			default:
			}
		}
		return nil

	case "host-metrics":
		if message.Version < PeerProtocolVersionV3 || message.HostMetrics == nil || message.ID != peerHostMetricsMessageID {
			return fmt.Errorf("invalid peer host metrics message")
		}
		c.manager.Telemetry().SetPeerHostMetrics(*message.HostMetrics, time.Now())
		return nil

	case "prepare":
		return c.handlePrepare(message)
	case "commit":
		return c.handleCommit(message)
	case "confirm":
		return c.handleConfirm(message)
	case "abort":
		return c.handleAbort(message)
	default:
		return fmt.Errorf("unknown peer runtime message type %q", message.Kind)
	}
}

func (c *PeerCoordinator) respond(kind, id, reason string) error {
	return c.sendMessage(PeerMessage{Kind: kind, ID: id, Error: reason})
}

func (c *PeerCoordinator) handlePrepare(message PeerMessage) error {
	c.mu.Lock()
	if outcome, completed := c.done[message.ID]; completed {
		c.mu.Unlock()
		return c.respond("rejected", message.ID, "transaction already completed: "+outcome)
	}
	if existing := c.inbound[message.ID]; existing != nil {
		if peerValues(existing.next) != message.Values {
			c.mu.Unlock()
			return c.respond("rejected", message.ID, "transaction ID was reused with different runtime values")
		}
		kind := "prepared"
		if existing.committed {
			kind = "committed"
		}
		c.mu.Unlock()
		return c.respond(kind, message.ID, "")
	}
	if len(c.waiting) != 0 {
		c.mu.Unlock()
		return c.respond("rejected", message.ID, "local peer update is already in progress")
	}
	if len(c.inbound) >= maxPeerTransactions {
		c.mu.Unlock()
		return c.respond("rejected", message.ID, "peer transaction capacity is full")
	}
	current := c.manager.Snapshot()
	next := mergePeerValues(current.Values, message.Values)
	if err := c.manager.ValidateValues(next); err != nil {
		c.mu.Unlock()
		return c.respond("rejected", message.ID, err.Error())
	}
	transaction := &peerTransaction{
		previous: current.Values,
		next:     next,
	}
	c.scheduleExpiryLocked(message.ID, transaction)
	c.inbound[message.ID] = transaction
	c.mu.Unlock()
	return c.respond("prepared", message.ID, "")
}

func (c *PeerCoordinator) handleCommit(message PeerMessage) error {
	c.mu.Lock()
	transaction := c.inbound[message.ID]
	if transaction == nil {
		outcome, completed := c.done[message.ID]
		c.mu.Unlock()
		if completed && outcome == "finalized" {
			return c.respond("committed", message.ID, "")
		}
		if completed {
			return c.respond("rejected", message.ID, "transaction already completed: "+outcome)
		}
		return c.respond("rejected", message.ID, "unknown or expired transaction")
	}
	if transaction.committed {
		c.mu.Unlock()
		return c.respond("committed", message.ID, "")
	}
	current := c.manager.Snapshot()
	if !samePeerValues(current.Values, transaction.previous) {
		delete(c.inbound, message.ID)
		transaction.timer.Stop()
		c.rememberDoneLocked(message.ID, "aborted")
		c.mu.Unlock()
		return c.respond("rejected", message.ID, "shared runtime values changed during prepare")
	}
	next := mergePeerValues(current.Values, peerValues(transaction.next))
	updated, err := c.manager.UpdateValuesAtRevision(current.Revision, next)
	if err != nil {
		delete(c.inbound, message.ID)
		transaction.timer.Stop()
		c.rememberDoneLocked(message.ID, "aborted")
		c.mu.Unlock()
		return c.respond("rejected", message.ID, fmt.Sprintf("runtime revision changed during commit: %v", err))
	}
	transaction.previous = current.Values
	transaction.next = updated.Values
	transaction.committed = true
	c.scheduleExpiryLocked(message.ID, transaction)
	c.mu.Unlock()
	return c.respond("committed", message.ID, "")
}

func (c *PeerCoordinator) handleConfirm(message PeerMessage) error {
	c.mu.Lock()
	transaction := c.inbound[message.ID]
	if transaction != nil {
		if !transaction.committed {
			c.mu.Unlock()
			return c.respond("rejected", message.ID, "transaction was not committed")
		}
		transaction.timer.Stop()
		delete(c.inbound, message.ID)
		c.rememberDoneLocked(message.ID, "finalized")
		c.mu.Unlock()
		return c.respond("finalized", message.ID, "")
	}
	outcome, completed := c.done[message.ID]
	c.mu.Unlock()
	if completed && outcome == "finalized" {
		return c.respond("finalized", message.ID, "")
	}
	if completed {
		return c.respond("rejected", message.ID, "transaction is not finalizable: "+outcome)
	}
	return c.respond("rejected", message.ID, "unknown or expired transaction")
}

func (c *PeerCoordinator) handleAbort(message PeerMessage) error {
	c.mu.Lock()
	transaction := c.inbound[message.ID]
	response := "aborted"
	if transaction != nil {
		if transaction.committed {
			if err := rollbackSharedValues(c.manager, transaction.previous, transaction.next); err != nil {
				c.scheduleExpiryLocked(message.ID, transaction)
				c.mu.Unlock()
				return c.respond("rejected", message.ID, fmt.Sprintf("peer runtime rollback deferred: %v", err))
			}
		}
		transaction.timer.Stop()
		delete(c.inbound, message.ID)
		c.rememberDoneLocked(message.ID, "aborted")
	} else if outcome, completed := c.done[message.ID]; completed {
		if outcome == "finalized" {
			response = "finalized"
		}
	} else {
		c.rememberDoneLocked(message.ID, "aborted")
	}
	c.mu.Unlock()
	return c.respond(response, message.ID, "")
}

func (c *PeerCoordinator) scheduleExpiryLocked(id string, transaction *peerTransaction) {
	if transaction.timer != nil {
		transaction.timer.Stop()
	}
	transaction.timerGeneration++
	generation := transaction.timerGeneration
	transaction.timer = time.AfterFunc(peerTransactionTimeout, func() { c.expire(id, generation) })
}

func (c *PeerCoordinator) expire(id string, generation uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	transaction := c.inbound[id]
	if transaction == nil || transaction.timerGeneration != generation {
		return
	}
	if transaction.committed {
		if err := rollbackSharedValues(c.manager, transaction.previous, transaction.next); err != nil {
			c.scheduleExpiryLocked(id, transaction)
			return
		}
	}
	delete(c.inbound, id)
	c.rememberDoneLocked(id, "aborted")
}

func (c *PeerCoordinator) rememberDoneLocked(id, outcome string) {
	c.done[id] = outcome
	c.doneIDs = append(c.doneIDs, id)
	if len(c.doneIDs) > 32 {
		oldest := c.doneIDs[0]
		c.doneIDs = c.doneIDs[1:]
		delete(c.done, oldest)
	}
}
