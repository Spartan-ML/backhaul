package runtimecfg

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type Profile string

const (
	ProfileLatency    Profile = "latency"
	ProfileBalanced   Profile = "balanced"
	ProfileThroughput Profile = "throughput"
)

const (
	MaxPoolTarget                  = 128
	MaxSocketBufferSize            = 64 << 20
	DefaultMinAdaptiveSocketBuffer = 64 << 10
	DefaultMaxAdaptiveSocketBuffer = 8 << 20
	MaxMSS                         = 65535
)

type Policy struct {
	Enabled             bool
	Profile             Profile
	MinPoolTarget       int
	MaxPoolTarget       int
	MinRetryInterval    time.Duration
	MaxRetryInterval    time.Duration
	MinKeepAlive        time.Duration
	MaxKeepAlive        time.Duration
	MinHeartbeat        time.Duration
	MaxHeartbeat        time.Duration
	MinSocketBufferSize int
	MaxSocketBufferSize int
	Cooldown            time.Duration
}

// Values are the effective runtime settings consumed by transport workers.
// PoolTarget updates active client pool supervisors. RetryInterval can reset an
// in-progress client reconnect wait. Heartbeat updates the active server control
// heartbeat ticker. KeepAlive and socket-buffer changes are applied to tracked
// established TCP tunnel sockets as well as newly created sockets. MSS remains
// a connection-creation option because it cannot be safely changed on all
// operating systems after a connection is established.
type Values struct {
	PoolTarget          int
	RetryInterval       time.Duration
	KeepAlive           time.Duration
	Heartbeat           time.Duration
	SocketReceiveBuffer int
	SocketSendBuffer    int
	MSS                 int
}

// Snapshot separates the immutable startup baseline from the effective values.
// Policy bounds changes to Values; adaptive controllers may update Values without
// changing BaseValues. BaseValues remains fixed for the lifetime of a Manager.
type Snapshot struct {
	Revision   uint64
	Policy     Policy
	BaseValues Values
	Values     Values
}

var ErrRevisionConflict = errors.New("runtime settings revision conflict")

type Manager struct {
	mu          sync.RWMutex
	current     Snapshot
	nextID      uint64
	subscribers map[uint64]chan Snapshot
	telemetry   *TelemetryCollector
	peer        *PeerCoordinator
}

func NewManager(policy Policy, values Values) (*Manager, error) {
	policy = normalizePolicy(policy)
	if err := validatePolicy(policy); err != nil {
		return nil, err
	}
	if err := validateValues(policy, values); err != nil {
		return nil, err
	}
	return &Manager{
		current:     Snapshot{Revision: 1, Policy: policy, BaseValues: values, Values: values},
		subscribers: make(map[uint64]chan Snapshot),
		telemetry:   NewTelemetryCollector(),
	}, nil
}

// Telemetry returns the manager-scoped transport collector. The collector is
// intentionally independent of configuration revisions and remains stable for
// the manager lifetime.
func (m *Manager) Telemetry() *TelemetryCollector {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.telemetry == nil {
		m.telemetry = NewTelemetryCollector()
	}
	return m.telemetry
}

func (m *Manager) Snapshot() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.current
}

func (m *Manager) ValidateValues(values Values) error {
	if m == nil {
		return fmt.Errorf("runtime settings manager is nil")
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return validateValues(m.current.Policy, values)
}

// PeerCoordinator returns the manager-scoped authenticated peer update
// coordinator. Transports attach it only after their control channel handshake.
func (m *Manager) PeerCoordinator() *PeerCoordinator {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.peer == nil {
		m.peer = newPeerCoordinator(m)
	}
	return m.peer
}

// ApplyPeerValues applies runtime settings only after the authenticated peer
// accepts the shared settings and the local revision can still be committed.
func (m *Manager) ApplyPeerValues(ctx context.Context, values Values) error {
	coordinator := m.PeerCoordinator()
	if coordinator == nil {
		return ErrPeerUnavailable
	}
	return coordinator.Apply(ctx, values)
}

func (m *Manager) UpdateValues(values Values) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := validateValues(m.current.Policy, values); err != nil {
		return Snapshot{}, err
	}
	if values == m.current.Values {
		return m.current, nil
	}
	m.current.Revision++
	m.current.Values = values
	m.publishLocked()
	return m.current, nil
}

func (m *Manager) UpdateValuesAtRevision(expectedRevision uint64, values Values) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.Revision != expectedRevision {
		return m.current, ErrRevisionConflict
	}
	if err := validateValues(m.current.Policy, values); err != nil {
		return Snapshot{}, err
	}
	if values == m.current.Values {
		return m.current, nil
	}
	m.current.Revision++
	m.current.Values = values
	m.publishLocked()
	return m.current, nil
}

// ResetValuesAtRevision restores the manager's effective values to the
// immutable startup baseline. The revision guard prevents a stale recovery or
// administrative action from overwriting a newer runtime update.
func (m *Manager) ResetValuesAtRevision(expectedRevision uint64) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.Revision != expectedRevision {
		return Snapshot{}, ErrRevisionConflict
	}
	if err := validateValues(m.current.Policy, m.current.BaseValues); err != nil {
		return Snapshot{}, fmt.Errorf("startup baseline is outside current policy: %w", err)
	}
	if m.current.Values == m.current.BaseValues {
		return m.current, nil
	}
	m.current.Revision++
	m.current.Values = m.current.BaseValues
	m.publishLocked()
	return m.current, nil
}

// UpdateAtRevision applies a policy and its effective values as one
// revision. Subscribers therefore never observe an intermediate policy/value
// combination during a coordinated runtime reconfiguration.
func (m *Manager) UpdateAtRevision(expectedRevision uint64, policy Policy, values Values) (Snapshot, error) {
	policy = normalizePolicy(policy)
	if err := validatePolicy(policy); err != nil {
		return Snapshot{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.Revision != expectedRevision {
		return Snapshot{}, ErrRevisionConflict
	}
	if err := validateValues(policy, m.current.BaseValues); err != nil {
		return Snapshot{}, fmt.Errorf("new policy excludes startup baseline values: %w", err)
	}
	if err := validateValues(policy, values); err != nil {
		return Snapshot{}, err
	}
	if policy == m.current.Policy && values == m.current.Values {
		return m.current, nil
	}

	m.current.Revision++
	m.current.Policy = policy
	m.current.Values = values
	m.publishLocked()
	return m.current, nil
}

func (m *Manager) UpdatePolicy(policy Policy) (Snapshot, error) {
	policy = normalizePolicy(policy)
	if err := validatePolicy(policy); err != nil {
		return Snapshot{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := validateValues(policy, m.current.BaseValues); err != nil {
		return Snapshot{}, fmt.Errorf("new policy excludes startup baseline values: %w", err)
	}
	if err := validateValues(policy, m.current.Values); err != nil {
		return Snapshot{}, fmt.Errorf("new policy excludes current runtime values: %w", err)
	}
	if policy == m.current.Policy {
		return m.current, nil
	}
	m.current.Revision++
	m.current.Policy = policy
	m.publishLocked()
	return m.current, nil
}

// Subscribe returns a one-element, latest-value channel. Slow consumers skip
// stale snapshots rather than blocking transport or controller goroutines.
func (m *Manager) Subscribe(ctx context.Context) <-chan Snapshot {
	if ctx == nil {
		updates := make(chan Snapshot, 1)
		updates <- m.Snapshot()
		close(updates)
		return updates
	}

	updates := make(chan Snapshot, 1)
	m.mu.Lock()
	if m.subscribers == nil {
		m.subscribers = make(map[uint64]chan Snapshot)
	}
	m.nextID++
	id := m.nextID
	m.subscribers[id] = updates
	updates <- m.current
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		m.mu.Lock()
		delete(m.subscribers, id)
		close(updates)
		m.mu.Unlock()
	}()
	return updates
}

func (m *Manager) publishLocked() {
	for _, subscriber := range m.subscribers {
		select {
		case subscriber <- m.current:
		default:
			select {
			case <-subscriber:
			default:
			}
			subscriber <- m.current
		}
	}
}

func normalizePolicy(policy Policy) Policy {
	if policy.Profile == "" {
		policy.Profile = ProfileBalanced
	}
	if policy.MinSocketBufferSize == 0 {
		policy.MinSocketBufferSize = DefaultMinAdaptiveSocketBuffer
	}
	if policy.MaxSocketBufferSize == 0 {
		policy.MaxSocketBufferSize = DefaultMaxAdaptiveSocketBuffer
	}
	return policy
}

func validatePolicy(policy Policy) error {
	switch policy.Profile {
	case ProfileLatency, ProfileBalanced, ProfileThroughput:
	default:
		return fmt.Errorf("unsupported adaptive profile %q", policy.Profile)
	}
	if policy.MinPoolTarget < 1 || policy.MaxPoolTarget < policy.MinPoolTarget || policy.MaxPoolTarget > MaxPoolTarget {
		return fmt.Errorf("pool bounds must satisfy 1 <= min <= max <= %d", MaxPoolTarget)
	}
	if !validDurationBounds(policy.MinRetryInterval, policy.MaxRetryInterval, time.Hour) {
		return fmt.Errorf("retry interval bounds must be positive, ordered, and no greater than one hour")
	}
	if !validDurationBounds(policy.MinKeepAlive, policy.MaxKeepAlive, 24*time.Hour) {
		return fmt.Errorf("keepalive bounds must be positive, ordered, and no greater than 24 hours")
	}
	if !validDurationBounds(policy.MinHeartbeat, policy.MaxHeartbeat, time.Hour) {
		return fmt.Errorf("heartbeat bounds must be positive, ordered, and no greater than one hour")
	}
	if policy.MinSocketBufferSize < 1024 ||
		policy.MaxSocketBufferSize < policy.MinSocketBufferSize ||
		policy.MaxSocketBufferSize > MaxSocketBufferSize {
		return fmt.Errorf("adaptive socket-buffer bounds must satisfy 1024 <= min <= max <= %d bytes", MaxSocketBufferSize)
	}
	if policy.Cooldown < 0 || policy.Cooldown > 24*time.Hour {
		return fmt.Errorf("adaptive cooldown must be between zero and 24 hours")
	}
	return nil
}

func validateValues(policy Policy, values Values) error {
	if values.PoolTarget < policy.MinPoolTarget || values.PoolTarget > policy.MaxPoolTarget {
		return fmt.Errorf("pool target %d is outside policy bounds [%d,%d]", values.PoolTarget, policy.MinPoolTarget, policy.MaxPoolTarget)
	}
	if values.RetryInterval < policy.MinRetryInterval || values.RetryInterval > policy.MaxRetryInterval {
		return fmt.Errorf("retry interval %s is outside policy bounds [%s,%s]", values.RetryInterval, policy.MinRetryInterval, policy.MaxRetryInterval)
	}
	if values.KeepAlive < policy.MinKeepAlive || values.KeepAlive > policy.MaxKeepAlive {
		return fmt.Errorf("keepalive %s is outside policy bounds [%s,%s]", values.KeepAlive, policy.MinKeepAlive, policy.MaxKeepAlive)
	}
	if values.Heartbeat < policy.MinHeartbeat || values.Heartbeat > policy.MaxHeartbeat {
		return fmt.Errorf("heartbeat %s is outside policy bounds [%s,%s]", values.Heartbeat, policy.MinHeartbeat, policy.MaxHeartbeat)
	}
	if values.SocketReceiveBuffer < 0 || values.SocketReceiveBuffer > MaxSocketBufferSize {
		return fmt.Errorf("socket receive buffer must be between zero and %d bytes", MaxSocketBufferSize)
	}
	if values.SocketSendBuffer < 0 || values.SocketSendBuffer > MaxSocketBufferSize {
		return fmt.Errorf("socket send buffer must be between zero and %d bytes", MaxSocketBufferSize)
	}
	if values.MSS < 0 || values.MSS > MaxMSS {
		return fmt.Errorf("MSS must be between zero and %d", MaxMSS)
	}
	return nil
}

func validDurationBounds(minimum, maximum, limit time.Duration) bool {
	return minimum > 0 && maximum >= minimum && maximum <= limit
}
