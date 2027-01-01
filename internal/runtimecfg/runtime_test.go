package runtimecfg

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/musix/backhaul/config"
)

func testPolicy() Policy {
	return Policy{
		Enabled: true, Profile: ProfileBalanced,
		MinPoolTarget: 1, MaxPoolTarget: 16,
		MinRetryInterval: 100 * time.Millisecond, MaxRetryInterval: 30 * time.Second,
		MinKeepAlive: time.Second, MaxKeepAlive: 10 * time.Minute,
		MinHeartbeat: time.Second, MaxHeartbeat: 2 * time.Minute,
		Cooldown:            15 * time.Second,
		MinSocketBufferSize: DefaultMinAdaptiveSocketBuffer, MaxSocketBufferSize: DefaultMaxAdaptiveSocketBuffer,
	}
}

func testValues() Values {
	return Values{
		PoolTarget: 4, RetryInterval: time.Second,
		KeepAlive: 30 * time.Second, Heartbeat: 20 * time.Second,
		SocketReceiveBuffer: 1 << 20, SocketSendBuffer: 1 << 20, MSS: 1400,
	}
}

func TestManagerValidatesAndVersionsUpdates(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	initial := manager.Snapshot()
	if initial.Revision != 1 {
		t.Fatalf("initial revision = %d, want 1", initial.Revision)
	}

	next := testValues()
	next.PoolTarget = 8
	next.RetryInterval = 2 * time.Second
	updated, err := manager.UpdateValues(next)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Revision != 2 || updated.Values != next {
		t.Fatalf("updated snapshot = %#v", updated)
	}

	unchanged, err := manager.UpdateValues(next)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Revision != updated.Revision {
		t.Fatalf("identical update advanced revision: %d -> %d", updated.Revision, unchanged.Revision)
	}
}

func TestManagerSeparatesBaseValuesAndResetsEffectiveValues(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	initial := manager.Snapshot()
	if initial.BaseValues != testValues() || initial.Values != testValues() {
		t.Fatalf("initial baseline/effective values = %#v/%#v", initial.BaseValues, initial.Values)
	}

	next := testValues()
	next.PoolTarget = 8
	updated, err := manager.UpdateValuesAtRevision(initial.Revision, next)
	if err != nil {
		t.Fatal(err)
	}
	if updated.BaseValues != initial.BaseValues || updated.Values != next {
		t.Fatalf("runtime update changed startup baseline: %#v", updated)
	}

	if _, err := manager.ResetValuesAtRevision(initial.Revision); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("stale reset error = %v, want ErrRevisionConflict", err)
	}
	reset, err := manager.ResetValuesAtRevision(updated.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if reset.Values != initial.BaseValues || reset.BaseValues != initial.BaseValues || reset.Revision != updated.Revision+1 {
		t.Fatalf("reset snapshot = %#v", reset)
	}
	unchanged, err := manager.ResetValuesAtRevision(reset.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Revision != reset.Revision {
		t.Fatalf("no-op reset advanced revision: %d -> %d", reset.Revision, unchanged.Revision)
	}
}

func TestManagerUpdatesPolicyAndValuesAtomically(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	initial := manager.Snapshot()
	policy := testPolicy()
	policy.MaxPoolTarget = 8
	values := testValues()
	values.PoolTarget = 8

	updated, err := manager.UpdateAtRevision(initial.Revision, policy, values)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Revision != initial.Revision+1 || updated.Policy != policy || updated.Values != values {
		t.Fatalf("atomic runtime update = %#v", updated)
	}
	if updated.BaseValues != initial.BaseValues {
		t.Fatalf("atomic runtime update changed startup baseline: %#v", updated.BaseValues)
	}
	if _, err := manager.UpdateAtRevision(initial.Revision, testPolicy(), testValues()); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("stale atomic update error = %v, want ErrRevisionConflict", err)
	}
}

func TestManagerPolicyMustContainStartupBaseline(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	current := testValues()
	current.PoolTarget = 2
	if _, err := manager.UpdateValues(current); err != nil {
		t.Fatal(err)
	}

	policy := testPolicy()
	policy.MaxPoolTarget = 3
	if _, err := manager.UpdatePolicy(policy); err == nil {
		t.Fatal("policy excluding startup baseline was accepted")
	}
	if got := manager.Snapshot().Policy; got != testPolicy() {
		t.Fatalf("rejected policy changed active policy: %#v", got)
	}
}

func TestManagerRejectsValuesOutsidePolicy(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	next := testValues()
	next.PoolTarget = 17
	if _, err := manager.UpdateValues(next); err == nil {
		t.Fatal("pool target outside policy bounds was accepted")
	}

	next = testValues()
	next.Heartbeat = 3 * time.Minute
	if _, err := manager.UpdateValues(next); err == nil {
		t.Fatal("heartbeat outside policy bounds was accepted")
	}
	if got := manager.Snapshot().Values; got != testValues() {
		t.Fatalf("rejected update changed active values: %#v", got)
	}
}

func TestManagerRejectsPolicyThatExcludesCurrentValues(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	policy := testPolicy()
	policy.MaxPoolTarget = 2
	if _, err := manager.UpdatePolicy(policy); err == nil {
		t.Fatal("policy excluding current pool target was accepted")
	}
	if got := manager.Snapshot().Policy; got != testPolicy() {
		t.Fatalf("rejected policy changed active policy: %#v", got)
	}
}

func TestManagerSubscribersReceiveLatestSnapshot(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	updates := manager.Subscribe(ctx)

	next := testValues()
	next.PoolTarget = 6
	if _, err := manager.UpdateValues(next); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-updates:
		if got.Revision != 2 || got.Values.PoolTarget != 6 {
			t.Fatalf("subscriber received stale snapshot: %#v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("subscriber did not receive update")
	}

	cancel()
	deadline := time.Now().Add(time.Second)
	for {
		manager.mu.RLock()
		subscriberCount := len(manager.subscribers)
		manager.mu.RUnlock()
		if subscriberCount == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscriber remained registered after cancellation: %d", subscriberCount)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestManagerRejectsInvalidPolicy(t *testing.T) {
	policy := testPolicy()
	policy.Profile = "unbounded"
	if _, err := NewManager(policy, testValues()); err == nil {
		t.Fatal("unsupported adaptive profile was accepted")
	}
}

func TestManagerRejectsStaleRevisionUpdates(t *testing.T) {
	manager, err := NewManager(testPolicy(), testValues())
	if err != nil {
		t.Fatal(err)
	}
	initial := manager.Snapshot()
	first := testValues()
	first.PoolTarget = 6
	if _, err := manager.UpdateValuesAtRevision(initial.Revision, first); err != nil {
		t.Fatal(err)
	}

	stale := testValues()
	stale.KeepAlive = 60 * time.Second
	if _, err := manager.UpdateValuesAtRevision(initial.Revision, stale); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("stale update error = %v, want ErrRevisionConflict", err)
	}
	if got := manager.Snapshot().Values; got != first {
		t.Fatalf("stale update overwrote current values: %#v", got)
	}
}

func TestManagerValidatesAdaptiveSocketBufferBounds(t *testing.T) {
	policy := testPolicy()
	policy.MinSocketBufferSize = 128 << 10
	policy.MaxSocketBufferSize = 4 << 20
	if _, err := NewManager(policy, testValues()); err != nil {
		t.Fatalf("valid adaptive socket-buffer bounds were rejected: %v", err)
	}

	invalid := []Policy{
		func() Policy {
			p := testPolicy()
			p.MinSocketBufferSize = 4 << 20
			p.MaxSocketBufferSize = 1 << 20
			return p
		}(),
		func() Policy {
			p := testPolicy()
			p.MinSocketBufferSize = 1 << 10
			p.MaxSocketBufferSize = MaxSocketBufferSize + 1
			return p
		}(),
		func() Policy {
			p := testPolicy()
			p.MinSocketBufferSize = 512
			p.MaxSocketBufferSize = 1 << 20
			return p
		}(),
	}
	for i, candidate := range invalid {
		if _, err := NewManager(candidate, testValues()); err == nil {
			t.Fatalf("invalid adaptive socket-buffer bounds case %d was accepted", i)
		}
	}
}

func TestClientValuesPreserveSharedHeartbeatBaseline(t *testing.T) {
	policy := testPolicy()
	values := ClientValues(config.ClientConfig{
		ConnectionPool: 4,
		RetryInterval:  3,
		Keepalive:      75,
	}, policy)
	if values.Heartbeat != 40*time.Second {
		t.Fatalf("default client heartbeat = %s, want 40s to match the server default", values.Heartbeat)
	}

	policy.MinHeartbeat = 60 * time.Second
	values = ClientValues(config.ClientConfig{
		ConnectionPool: 4,
		RetryInterval:  3,
		Keepalive:      75,
	}, policy)
	if values.Heartbeat != policy.MinHeartbeat {
		t.Fatalf("client heartbeat below runtime policy minimum: got %s, want %s", values.Heartbeat, policy.MinHeartbeat)
	}
}

func TestPolicyFromConfigLoadsAdaptiveSocketBufferBounds(t *testing.T) {
	policy := PolicyFromConfig(config.RuntimeConfig{
		MinSocketBufferSize: 128 << 10,
		MaxSocketBufferSize: 4 << 20,
	})
	if policy.MinSocketBufferSize != 128<<10 || policy.MaxSocketBufferSize != 4<<20 {
		t.Fatalf("adaptive socket-buffer policy bounds = [%d,%d], want [%d,%d]",
			policy.MinSocketBufferSize, policy.MaxSocketBufferSize, 128<<10, 4<<20)
	}
}
