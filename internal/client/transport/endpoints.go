package transport

import (
	"sync"
	"time"
)

// EndpointSelector keeps established connections untouched while directing
// new dials away from endpoints in cooldown. The first configured endpoint is
// preferred again after its cooldown and a successful probe.
type EndpointSelector struct {
	mu        sync.Mutex
	endpoints []endpointHealth
}

type endpointHealth struct {
	address    string
	failures   uint32
	retryAt    time.Time
	probing    bool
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
	return s.selectAt(time.Now())
}

func (s *EndpointSelector) selectAt(now time.Time) (string, bool) {
	if s == nil {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.endpoints) == 0 {
		return "", false
	}

	for offset := 0; offset < len(s.endpoints); offset++ {
		index := offset
		endpoint := &s.endpoints[index]
		if endpoint.probing || (!endpoint.retryAt.IsZero() && now.Before(endpoint.retryAt)) {
			continue
		}
		if endpoint.failures > 0 {
			endpoint.probing = true
		}
		return endpoint.address, true
	}
	return "", false
}

func (s *EndpointSelector) MarkSuccess(address string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		if s.endpoints[i].address == address {
			s.endpoints[i].failures = 0
			s.endpoints[i].retryAt = time.Time{}
			s.endpoints[i].probing = false
			return
		}
	}
}

func (s *EndpointSelector) MarkFailure(address string) {
	s.markFailureAt(address, time.Now())
}

func (s *EndpointSelector) markFailureAt(address string, now time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		endpoint := &s.endpoints[i]
		if endpoint.address != address {
			continue
		}
		endpoint.failures++
		delay := endpointInitialCooldown
		for n := uint32(1); n < endpoint.failures && delay < endpointMaxCooldown; n++ {
			delay *= 2
		}
		if delay > endpointMaxCooldown {
			delay = endpointMaxCooldown
		}
		endpoint.retryAt = now.Add(delay)
		endpoint.probing = false
		return
	}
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
	if selector == nil {
		return primary, primary != ""
	}
	return selector.Select()
}

func (s *EndpointSelector) ReleaseProbe(address string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.endpoints {
		if s.endpoints[i].address == address {
			s.endpoints[i].probing = false
			return
		}
	}
}
