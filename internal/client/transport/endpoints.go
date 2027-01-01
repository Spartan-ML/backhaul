package transport

import (
	"sync"
	"time"

	"github.com/musix/backhaul/internal/runtimecfg"
)

// EndpointSelector keeps established connections untouched while directing
// new dials away from endpoints in cooldown. The first configured endpoint is
// preferred again after its cooldown and a successful probe.
type EndpointSelector struct {
	mu        sync.Mutex
	endpoints []endpointHealth
}

type EndpointAttempt struct {
	Address    string
	ID         uint64
	Generation uint64
	Probe      bool
}

type endpointHealth struct {
	address        string
	failures       uint32
	retryAt        time.Time
	probingAttempt uint64
	nextAttemptID  uint64
	generation     uint64
	inFlight       map[uint64]struct{}
}

const (
	endpointInitialCooldown = time.Second
	endpointMaxCooldown     = time.Minute
	maxRemoteEndpoints      = 8
)

func NewEndpointSelector(addresses []string) *EndpointSelector {
	seen := make(map[string]struct{}, len(addresses))
	selector := &EndpointSelector{}
	for _, address := range addresses {
		if address == "" {
			continue
		}
		if _, exists := seen[address]; exists {
			continue
		}
		seen[address] = struct{}{}
		if len(selector.endpoints) == maxRemoteEndpoints {
			break
		}
		selector.endpoints = append(selector.endpoints, endpointHealth{address: address})
	}
	return selector
}

// Select returns one currently eligible endpoint. A recovering endpoint gets
// a single half-open probe; concurrent workers continue using healthy backups.
func (s *EndpointSelector) Select() (string, bool) {
	attempt, ok := s.selectAttemptAt(time.Now())
	return attempt.Address, ok
}

func (s *EndpointSelector) selectAt(now time.Time) (string, bool) {
	attempt, ok := s.selectAttemptAt(now)
	return attempt.Address, ok
}

func (s *EndpointSelector) SelectAttempt() (EndpointAttempt, bool) {
	return s.selectAttemptAt(time.Now())
}

func (s *EndpointSelector) selectAttemptAt(now time.Time) (EndpointAttempt, bool) {
	if s == nil {
		return EndpointAttempt{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.endpoints) == 0 {
		return EndpointAttempt{}, false
	}

	for offset := 0; offset < len(s.endpoints); offset++ {
		index := offset
		endpoint := &s.endpoints[index]
		if endpoint.probingAttempt != 0 || (!endpoint.retryAt.IsZero() && now.Before(endpoint.retryAt)) {
			continue
		}
		if endpoint.failures > 0 && len(endpoint.inFlight) > 0 {
			continue
		}
		endpoint.nextAttemptID++
		attempt := endpoint.nextAttemptID
		if endpoint.inFlight == nil {
			endpoint.inFlight = make(map[uint64]struct{})
		}
		endpoint.inFlight[attempt] = struct{}{}
		probe := endpoint.failures > 0
		if probe {
			endpoint.probingAttempt = attempt
		}
		return EndpointAttempt{Address: endpoint.address, ID: attempt, Generation: endpoint.generation, Probe: probe}, true
	}
	return EndpointAttempt{}, false
}

func (s *EndpointSelector) MarkSuccess(address string) {
	attempt := s.beginAttempt(address)
	s.CompleteSuccess(attempt)
}

func (s *EndpointSelector) MarkFailure(address string, managers ...*runtimecfg.Manager) {
	attempt := s.beginAttempt(address)
	s.CompleteFailure(attempt, time.Now(), managers...)
}

func (s *EndpointSelector) markFailureAt(address string, now time.Time) {
	attempt := s.beginAttempt(address)
	s.CompleteFailure(attempt, now)
}

func (s *EndpointSelector) beginAttempt(address string) EndpointAttempt {
	if s == nil || address == "" {
		return EndpointAttempt{Address: address}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		endpoint := &s.endpoints[i]
		if endpoint.address == address {
			endpoint.generation++
			endpoint.inFlight = make(map[uint64]struct{})
			endpoint.probingAttempt = 0
			endpoint.nextAttemptID++
			if endpoint.inFlight == nil {
				endpoint.inFlight = make(map[uint64]struct{})
			}
			endpoint.inFlight[endpoint.nextAttemptID] = struct{}{}
			return EndpointAttempt{Address: address, ID: endpoint.nextAttemptID, Generation: endpoint.generation}
		}
	}
	return EndpointAttempt{Address: address}
}

// CompleteSuccess and CompleteFailure ignore results from attempts superseded
// by a later-started attempt. This prevents late dial completions from undoing
// a newer endpoint health decision.
func (s *EndpointSelector) CompleteSuccess(attempt EndpointAttempt) bool {
	if s == nil || attempt.ID == 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		endpoint := &s.endpoints[i]
		if endpoint.address != attempt.Address || attempt.Generation != endpoint.generation || (attempt.Probe && endpoint.probingAttempt != attempt.ID) {
			continue
		}
		if _, active := endpoint.inFlight[attempt.ID]; !active {
			continue
		}
		delete(endpoint.inFlight, attempt.ID)
		endpoint.generation++
		endpoint.inFlight = make(map[uint64]struct{})
		endpoint.probingAttempt = 0
		endpoint.failures = 0
		endpoint.retryAt = time.Time{}
		return true
	}
	return false
}

func (s *EndpointSelector) CompleteFailure(attempt EndpointAttempt, now time.Time, managers ...*runtimecfg.Manager) bool {
	if s == nil || attempt.ID == 0 {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		endpoint := &s.endpoints[i]
		if endpoint.address != attempt.Address || attempt.Generation != endpoint.generation || (attempt.Probe && endpoint.probingAttempt != attempt.ID) {
			continue
		}
		if _, active := endpoint.inFlight[attempt.ID]; !active {
			continue
		}
		delete(endpoint.inFlight, attempt.ID)
		if attempt.Probe {
			endpoint.generation++
			endpoint.inFlight = make(map[uint64]struct{})
			endpoint.probingAttempt = 0
		}
		endpoint.failures++
		delay := endpointInitialCooldown
		for n := uint32(1); n < endpoint.failures && delay < endpointMaxCooldown; n++ {
			delay *= 2
		}
		if delay > endpointMaxCooldown {
			delay = endpointMaxCooldown
		}
		var manager *runtimecfg.Manager
		if len(managers) > 0 {
			manager = managers[0]
		}
		delay = recoveryDelay(delay, endpointMaxCooldown, manager, now)
		endpoint.retryAt = now.Add(delay)
		return true
	}
	return false
}

// Diagnostics returns endpoint health without exposing configured addresses.
func (s *EndpointSelector) Diagnostics(now time.Time) []EndpointRecoveryDiagnostic {
	if s == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]EndpointRecoveryDiagnostic, 0, len(s.endpoints))
	for index := range s.endpoints {
		e := &s.endpoints[index]
		state := "healthy"
		remaining := int64(0)
		if e.probingAttempt != 0 {
			state = "half_open"
		} else if !e.retryAt.IsZero() && now.Before(e.retryAt) {
			state = "cooldown"
			remaining = e.retryAt.Sub(now).Milliseconds()
		} else if e.failures > 0 {
			state = "probe_ready"
		}
		result = append(result, EndpointRecoveryDiagnostic{
			Index: index, State: state, ConsecutiveFailures: e.failures,
			CooldownRemainingMS: remaining, HalfOpenProbe: e.probingAttempt != 0,
			InFlightDials: len(e.inFlight),
		})
	}
	return result
}

func (s *EndpointSelector) Addresses() []string {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	addresses := make([]string, len(s.endpoints))
	for i := range s.endpoints {
		addresses[i] = s.endpoints[i].address
	}
	return addresses
}

func selectEndpoint(primary string, selector *EndpointSelector) (string, bool) {
	attempt, ok := selectEndpointAttempt(primary, selector)
	return attempt.Address, ok
}

func selectEndpointAttempt(primary string, selector *EndpointSelector) (EndpointAttempt, bool) {
	if selector == nil {
		return EndpointAttempt{Address: primary}, primary != ""
	}
	return selector.SelectAttempt()
}

func (s *EndpointSelector) ReleaseProbe(address string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		if s.endpoints[i].address == address && s.endpoints[i].probingAttempt != 0 {
			delete(s.endpoints[i].inFlight, s.endpoints[i].probingAttempt)
			s.endpoints[i].probingAttempt = 0
			return
		}
	}
}

func (s *EndpointSelector) ReleaseAttempt(attempt EndpointAttempt) {
	if s == nil || attempt.ID == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		endpoint := &s.endpoints[i]
		if endpoint.address != attempt.Address {
			continue
		}
		if endpoint.generation == attempt.Generation {
			delete(endpoint.inFlight, attempt.ID)
			if attempt.Probe && endpoint.probingAttempt == attempt.ID {
				endpoint.probingAttempt = 0
			}
		}
		return
	}
}
