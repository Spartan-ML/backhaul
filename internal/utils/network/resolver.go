package network

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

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
