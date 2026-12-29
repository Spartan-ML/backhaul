package network

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ResolveUDPAddrCandidatesContext returns every usable address from DNS in
// resolver order. Callers can attempt subsequent answers when one path fails.
func ResolveUDPAddrCandidatesContext(ctx context.Context, address string) ([]*net.UDPAddr, error) {
	address = strings.TrimSpace(address)
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("invalid UDP address %q: %w", address, err)
	}
	if host == "" {
		return nil, fmt.Errorf("UDP address %q has an empty host", address)
	}
	port, err := parsePort(portText)
	if err != nil {
		return nil, err
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if ip := net.ParseIP(host); ip != nil {
		return []*net.UDPAddr{{IP: ip, Port: port}}, nil
	}
	if zoneIndex := strings.LastIndex(host, "%"); zoneIndex > 0 {
		if ip := net.ParseIP(host[:zoneIndex]); ip != nil {
			return []*net.UDPAddr{{IP: ip, Port: port, Zone: host[zoneIndex+1:]}}, nil
		}
	}

	resolved, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("resolve UDP host %q: %w", host, err)
	}
	candidates := udpAddrCandidatesFromIPs(resolved, port)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("UDP host %q resolved to no IP addresses", host)
	}
	return candidates, nil
}

// ResolveUDPAddrContext preserves the original single-address API for callers
// that do not need explicit fallback across DNS answers.
func ResolveUDPAddrContext(ctx context.Context, address string) (*net.UDPAddr, error) {
	candidates, err := ResolveUDPAddrCandidatesContext(ctx, address)
	if err != nil {
		return nil, err
	}
	return candidates[0], nil
}

func udpAddrCandidatesFromIPs(resolved []net.IPAddr, port int) []*net.UDPAddr {
	candidates := make([]*net.UDPAddr, 0, len(resolved))
	seen := make(map[string]struct{}, len(resolved))
	for _, candidate := range resolved {
		if candidate.IP == nil {
			continue
		}
		addr := &net.UDPAddr{IP: candidate.IP, Port: port, Zone: candidate.Zone}
		key := addr.String()
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		candidates = append(candidates, addr)
	}
	return candidates
}

// ResolveRemoteAddr parses either a local port ("443") or a host:port target.
// IPv6 literals must use the standard bracketed form, e.g. "[2001:db8::1]:443".
func ResolveRemoteAddr(remoteAddr string) (int, string, error) {
	remoteAddr = strings.TrimSpace(remoteAddr)
	if remoteAddr == "" {
		return 0, "", fmt.Errorf("remote address is empty")
	}

	if !strings.Contains(remoteAddr, ":") {
		port, err := parsePort(remoteAddr)
		if err != nil {
			return 0, "", err
		}
		return port, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), nil
	}

	host, portText, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return 0, "", fmt.Errorf("invalid remote address %q (use host:port or [ipv6]:port): %w", remoteAddr, err)
	}
	if host == "" {
		return 0, "", fmt.Errorf("remote address %q has an empty host", remoteAddr)
	}

	port, err := parsePort(portText)
	if err != nil {
		return 0, "", err
	}
	return port, net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func parsePort(value string) (int, error) {
	port, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid port %q: expected an integer between 1 and 65535", value)
	}
	return port, nil
}
