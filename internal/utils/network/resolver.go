package network

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ResolveUDPAddrContext resolves a UDP host:port using the supplied context.
// IP literals are parsed locally without performing a DNS lookup.
func ResolveUDPAddrContext(ctx context.Context, address string) (*net.UDPAddr, error) {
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

	if ip := net.ParseIP(host); ip != nil {
		return &net.UDPAddr{IP: ip, Port: port}, nil
	}
	if zoneIndex := strings.LastIndex(host, "%"); zoneIndex > 0 {
		if ip := net.ParseIP(host[:zoneIndex]); ip != nil {
			return &net.UDPAddr{IP: ip, Port: port, Zone: host[zoneIndex+1:]}, nil
		}
	}

	resolved, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("resolve UDP host %q: %w", host, err)
	}
	for _, candidate := range resolved {
		if candidate.IP != nil {
			return &net.UDPAddr{IP: candidate.IP, Port: port, Zone: candidate.Zone}, nil
		}
	}
	return nil, fmt.Errorf("UDP host %q resolved to no IP addresses", host)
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
	port, err := strconv.Atoi(value)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid port %q: expected an integer between 1 and 65535", value)
	}
	return port, nil
}
