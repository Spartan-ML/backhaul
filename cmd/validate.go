package cmd

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"unicode"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/security"
)

func validateConfig(cfg *config.Config) error {
	applyDefaults(cfg)
	isServer := strings.TrimSpace(cfg.Server.BindAddr) != ""
	isClient := strings.TrimSpace(cfg.Client.RemoteAddr) != "" || len(cfg.Client.RemoteAddrs) > 0
	if isServer == isClient {
		return fmt.Errorf("configure exactly one of [server] bind_addr or [client] remote_addr/remote_addrs")
	}
	if !isServer && strings.TrimSpace(cfg.Client.RemoteAddr) == "" && len(cfg.Client.RemoteAddrs) > 0 {
		cfg.Client.RemoteAddr = strings.TrimSpace(cfg.Client.RemoteAddrs[0])
		cfg.Client.RemoteAddrs = cfg.Client.RemoteAddrs[1:]
	}
	if err := validateRuntimeConfig(cfg.Runtime, isServer, cfg.Client.ConnectionPool, cfg.Client.RetryInterval, cfg.Client.Keepalive, cfg.Server.Keepalive, cfg.Server.Heartbeat); err != nil {
		return err
	}
	if isServer {
		if err := validateServerResourceLimits(&cfg.Server); err != nil {
			return err
		}
	} else {
		if err := validateClientResourceLimits(&cfg.Client); err != nil {
			return err
		}
	}

	if isServer {
		if !validTransport(cfg.Server.Transport) {
			return fmt.Errorf("server transport is missing or unsupported")
		}
		if err := resolveToken(&cfg.Server.Token, cfg.Server.TokenEnv); err != nil {
			return fmt.Errorf("server token: %w", err)
		}
		if err := validateToken(cfg.Server.Token); err != nil {
			return fmt.Errorf("server token: %w", err)
		}
		if cfg.Server.TLSCertFile == "" || cfg.Server.TLSKeyFile == "" || cfg.Server.TLSClientCAFile == "" {
			return fmt.Errorf("server requires tls_cert, tls_key, and tls_client_ca for mutual TLS")
		}
		if err := validateListenAddress(cfg.Server.BindAddr); err != nil {
			return fmt.Errorf("server bind_addr: %w", err)
		}
		if err := validateMonitoringPort(cfg.Server.WebPort); err != nil {
			return fmt.Errorf("server web_port: %w", err)
		}
		if cfg.Server.AcceptUDP && cfg.Server.Transport != config.TCP {
			return fmt.Errorf("accept_udp is supported only by the tcp transport")
		}
		if cfg.Server.ProxyProtocol && cfg.Server.Transport != config.TCP && cfg.Server.Transport != config.TCPMUX && cfg.Server.Transport != config.WSMUX && cfg.Server.Transport != config.WSSMUX {
			return fmt.Errorf("proxy_protocol is supported only by tcp, tcpmux, wsmux, and wssmux transports")
		}
		if err := validatePortMappings(cfg.Server.Ports); err != nil {
			return fmt.Errorf("server ports: %w", err)
		}
		return nil
	}

	if !validTransport(cfg.Client.Transport) {
		return fmt.Errorf("client transport is missing or unsupported")
	}
	if err := resolveToken(&cfg.Client.Token, cfg.Client.TokenEnv); err != nil {
		return fmt.Errorf("client token: %w", err)
	}
	if err := validateToken(cfg.Client.Token); err != nil {
		return fmt.Errorf("client token: %w", err)
	}
	if cfg.Client.TLSCertFile == "" || cfg.Client.TLSKeyFile == "" || cfg.Client.TLSCAFile == "" {
		return fmt.Errorf("client requires tls_cert, tls_key, and tls_ca for mutual TLS")
	}
	if err := validateRemoteAddress(cfg.Client.RemoteAddr); err != nil {
		return fmt.Errorf("client remote_addr: %w", err)
	}
	if err := validateRemoteEndpoints(cfg.Client.RemoteAddr, cfg.Client.RemoteAddrs, cfg.Client.TLSServerName); err != nil {
		return err
	}
	if err := validateMonitoringPort(cfg.Client.WebPort); err != nil {
		return fmt.Errorf("client web_port: %w", err)
	}
	if cfg.Client.EdgeIP != "" {
		if net.ParseIP(cfg.Client.EdgeIP) == nil {
			return fmt.Errorf("client edge_ip must be a valid IPv4 or IPv6 address")
		}
		if cfg.Client.Transport != config.WS && cfg.Client.Transport != config.WSS && cfg.Client.Transport != config.WSMUX && cfg.Client.Transport != config.WSSMUX {
			return fmt.Errorf("client edge_ip is supported only by ws, wss, wsmux, and wssmux transports")
		}
	}
	return nil
}

func validateRuntimeConfig(runtime config.RuntimeConfig, isServer bool, clientPool, clientRetry, clientKeepAlive, serverKeepAlive, serverHeartbeat int) error {
	switch runtime.Profile {
	case "latency", "balanced", "throughput":
	default:
		return fmt.Errorf("runtime.profile must be latency, balanced, or throughput")
	}
	if runtime.MinPoolTarget < 1 || runtime.MaxPoolTarget < runtime.MinPoolTarget || runtime.MaxPoolTarget > maxConfigConnectionPool {
		return fmt.Errorf("runtime pool bounds must satisfy 1 <= min_pool_target <= max_pool_target <= %d", maxConfigConnectionPool)
	}
	if runtime.MinRetryInterval < 1 || runtime.MaxRetryInterval < runtime.MinRetryInterval || runtime.MaxRetryInterval > maxConfigRetrySeconds {
		return fmt.Errorf("runtime retry bounds must satisfy 1 <= min_retry_interval <= max_retry_interval <= %d seconds", maxConfigRetrySeconds)
	}
	if runtime.MinKeepAlive < 1 || runtime.MaxKeepAlive < runtime.MinKeepAlive || runtime.MaxKeepAlive > maxConfigKeepaliveSeconds {
		return fmt.Errorf("runtime keepalive bounds must satisfy 1 <= min_keepalive <= max_keepalive <= %d seconds", maxConfigKeepaliveSeconds)
	}
	if runtime.MinHeartbeat < 1 || runtime.MaxHeartbeat < runtime.MinHeartbeat || runtime.MaxHeartbeat > maxConfigHeartbeatSeconds {
		return fmt.Errorf("runtime heartbeat bounds must satisfy 1 <= min_heartbeat <= max_heartbeat <= %d seconds", maxConfigHeartbeatSeconds)
	}
	if runtime.Cooldown < 0 || runtime.Cooldown > 86400 {
		return fmt.Errorf("runtime.cooldown must be between 0 and 86400 seconds")
	}
	if runtime.MinSocketBufferSize < 1024 ||
		runtime.MaxSocketBufferSize < runtime.MinSocketBufferSize ||
		runtime.MaxSocketBufferSize > maxConfigSocketBufferBytes {
		return fmt.Errorf("runtime socket buffer bounds must satisfy 1024 <= min_socket_buffer_size <= max_socket_buffer_size <= %d bytes", maxConfigSocketBufferBytes)
	}
	if isServer {
		if serverKeepAlive < runtime.MinKeepAlive || serverKeepAlive > runtime.MaxKeepAlive {
			return fmt.Errorf("server.keepalive_period must be within runtime keepalive bounds")
		}
		if serverHeartbeat < runtime.MinHeartbeat || serverHeartbeat > runtime.MaxHeartbeat {
			return fmt.Errorf("server.heartbeat must be within runtime heartbeat bounds")
		}
		return nil
	}
	if clientPool < runtime.MinPoolTarget || clientPool > runtime.MaxPoolTarget {
		return fmt.Errorf("client.connection_pool must be within runtime pool bounds")
	}
	if clientRetry < runtime.MinRetryInterval || clientRetry > runtime.MaxRetryInterval {
		return fmt.Errorf("client.retry_interval must be within runtime retry bounds")
	}
	if clientKeepAlive < runtime.MinKeepAlive || clientKeepAlive > runtime.MaxKeepAlive {
		return fmt.Errorf("client.keepalive_period must be within runtime keepalive bounds")
	}
	return nil
}

func resolveToken(token *string, envName string) error {
	if envName == "" {
		return nil
	}
	if *token != "" {
		return fmt.Errorf("set either token or token_env, not both")
	}
	value, ok := os.LookupEnv(envName)
	if !ok || value == "" {
		return fmt.Errorf("environment variable %s is unset or empty", envName)
	}
	*token = value
	return nil
}

func validateToken(token string) error {
	if len(token) < security.MinimumTokenLength || len(token) > 1024 {
		return fmt.Errorf("must be between %d and 1024 bytes; generate a new secret with openssl rand -base64 48", security.MinimumTokenLength)
	}
	for _, r := range token {
		if r < 0x21 || r > 0x7e {
			return fmt.Errorf("must contain printable non-space ASCII characters only")
		}
	}
	return nil
}

func validTransport(transport config.TransportType) bool {
	switch transport {
	case config.TCP, config.TCPMUX, config.WS, config.WSS, config.WSMUX, config.WSSMUX, config.UDP:
		return true
	default:
		return false
	}
}

func validateRemoteAddress(address string) error {
	if err := validateListenAddress(address); err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	if strings.TrimSpace(host) == "" {
		return fmt.Errorf("remote host must not be empty")
	}
	if isUnspecifiedIPHost(host) {
		return fmt.Errorf("remote host must not be an unspecified IP address")
	}
	return nil
}

const maxClientRemoteEndpoints = 8

func validateRemoteEndpoints(primary string, fallbacks []string, serverName string) error {
	if len(fallbacks)+1 > maxClientRemoteEndpoints {
		return fmt.Errorf("client remote_addrs supports at most %d total endpoints", maxClientRemoteEndpoints)
	}
	seen := map[string]struct{}{primary: {}}
	primaryHost, _, _ := net.SplitHostPort(primary)
	for i, address := range fallbacks {
		if err := validateRemoteAddress(address); err != nil {
			return fmt.Errorf("client remote_addrs[%d]: %w", i, err)
		}
		if _, exists := seen[address]; exists {
			return fmt.Errorf("client remote_addrs[%d] duplicates endpoint %q", i, address)
		}
		seen[address] = struct{}{}
		host, _, _ := net.SplitHostPort(address)
		if !strings.EqualFold(strings.Trim(host, "[]"), strings.Trim(primaryHost, "[]")) && strings.TrimSpace(serverName) == "" {
			return fmt.Errorf("client tls_server_name is required when remote endpoints use different hostnames")
		}
	}
	return nil
}

func validateMonitoringPort(port int) error {
	if port < 0 || port > 65535 {
		return fmt.Errorf("must be between 0 and 65535 (0 disables the monitoring interface)")
	}
	return nil
}

func validateListenAddress(address string) error {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("must be host:port (including brackets around IPv6 literals): %w", err)
	}
	if host == "*" || strings.TrimSpace(host) != host || strings.IndexFunc(host, unicode.IsSpace) >= 0 {
		return fmt.Errorf("host must be empty for a wildcard listener or a valid address without whitespace")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}
	return nil
}

const maxPortRangeSize = 4096

func validatePortMappings(mappings []string) error {
	totalListeners := 0
	seenLocalListeners := make(map[string]int)
	seenWildcardPorts := make(map[string]int)
	seenSpecificPorts := make(map[string]int)
	for i, mapping := range mappings {
		mapping = strings.TrimSpace(mapping)
		parts := strings.Split(mapping, "=")
		if len(parts) < 1 || len(parts) > 2 || strings.TrimSpace(parts[0]) == "" {
			return fmt.Errorf("mapping %d %q must use local=remote or local-port syntax", i, mapping)
		}

		local := strings.TrimSpace(parts[0])
		listenerCount := 1
		var localListeners []string
		if strings.Contains(local, "-") && !strings.Contains(local, ":") {
			rangeParts := strings.Split(local, "-")
			if len(rangeParts) != 2 {
				return fmt.Errorf("mapping %d %q has an invalid port range", i, mapping)
			}
			start, err := parsePort(rangeParts[0])
			if err != nil {
				return fmt.Errorf("mapping %d start port: %w", i, err)
			}
			end, err := parsePort(rangeParts[1])
			if err != nil {
				return fmt.Errorf("mapping %d end port: %w", i, err)
			}
			if end < start {
				return fmt.Errorf("mapping %d has an end port smaller than its start port", i)
			}
			listenerCount = end - start + 1
			for port := start; port <= end; port++ {
				localListeners = append(localListeners, net.JoinHostPort("", strconv.Itoa(port)))
			}
		} else if len(parts) == 1 || isNumericPort(local) {
			port, err := parsePort(local)
			if err != nil {
				return fmt.Errorf("mapping %d local port: %w", i, err)
			}
			localListeners = append(localListeners, net.JoinHostPort("", strconv.Itoa(port)))
		} else {
			if err := validateListenAddress(local); err != nil {
				return fmt.Errorf("mapping %d local address: %w", i, err)
			}
			host, portText, _ := net.SplitHostPort(local)
			port, _ := parsePort(portText)
			if ip := net.ParseIP(host); ip != nil {
				host = ip.String()
			} else {
				host = strings.TrimSuffix(strings.ToLower(host), ".")
			}
			localListeners = append(localListeners, net.JoinHostPort(host, strconv.Itoa(port)))
		}

		for _, listener := range localListeners {
			host, port, _ := net.SplitHostPort(listener)
			if previous, exists := seenLocalListeners[listener]; exists {
				return fmt.Errorf("mapping %d duplicates local listener %s already declared by mapping %d", i, listener, previous)
			}
			if isWildcardBindHost(host) {
				if previous, exists := seenSpecificPorts[port]; exists {
					return fmt.Errorf("mapping %d wildcard listener on port %s overlaps a specific listener already declared by mapping %d", i, port, previous)
				}
				if previous, exists := seenWildcardPorts[port]; exists {
					return fmt.Errorf("mapping %d wildcard listener on port %s overlaps another wildcard listener already declared by mapping %d", i, port, previous)
				}
				seenWildcardPorts[port] = i
			} else {
				if previous, exists := seenWildcardPorts[port]; exists {
					return fmt.Errorf("mapping %d listener %s overlaps a wildcard listener already declared by mapping %d", i, listener, previous)
				}
				if _, exists := seenSpecificPorts[port]; !exists {
					seenSpecificPorts[port] = i
				}
			}
			seenLocalListeners[listener] = i
		}

		totalListeners += listenerCount
		if totalListeners > maxPortRangeSize {
			return fmt.Errorf("port mappings expand to more than %d local listeners", maxPortRangeSize)
		}

		if len(parts) == 2 {
			remote := strings.TrimSpace(parts[1])
			if remote == "" {
				return fmt.Errorf("mapping %d %q has an empty remote target", i, mapping)
			}
			if err := validateRemoteTarget(remote); err != nil {
				return fmt.Errorf("mapping %d remote target: %w", i, err)
			}
		}
	}
	return nil
}

func isNumericPort(value string) bool {
	_, err := strconv.Atoi(value)
	return err == nil
}

func isWildcardBindHost(host string) bool {
	if host == "" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsUnspecified()
}

func isUnspecifiedIPHost(host string) bool {
	if zone := strings.LastIndex(host, "%"); zone >= 0 {
		host = host[:zone]
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsUnspecified()
}

func validateRemoteTarget(address string) error {
	if _, err := strconv.Atoi(address); err == nil {
		_, err = parsePort(address)
		return err
	}
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("must be a port or host:port (IPv6 addresses must be bracketed): %w", err)
	}
	if host == "" || host == "*" || strings.TrimSpace(host) != host || strings.IndexFunc(host, unicode.IsSpace) >= 0 || isUnspecifiedIPHost(host) {
		return fmt.Errorf("host must be a specific destination address without whitespace or an unspecified IP")
	}
	_, err = parsePort(portText)
	return err
}

func parsePort(value string) (int, error) {
	port, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("port %q must be an integer between 1 and 65535", value)
	}
	return port, nil
}

const (
	maxConfigChannelSize       = 65536
	maxConfigConnectionPool    = 128 // Must match internal/client/transport.maxDynamicPoolConnections.
	maxConfigMuxConcurrency    = 64
	maxConfigMuxFrameSize      = 65535
	maxConfigMuxBufferBytes    = 64 * 1024 * 1024
	maxConfigKeepaliveSeconds  = 24 * 60 * 60
	maxConfigHeartbeatSeconds  = 60 * 60
	maxConfigRetrySeconds      = 60 * 60
	maxConfigDialTimeoutSecond = 5 * 60
	maxConfigSocketBufferBytes = 64 * 1024 * 1024
)

func validateOptionalLimit(name string, value, minimum, maximum int) error {
	// Zero means that applyDefaults will provide the documented default. Keep
	// this helper usable by tests and callers that validate pre-default configs.
	if value == 0 {
		return nil
	}
	if value < minimum || value > maximum {
		return fmt.Errorf("%s must be between %d and %d", name, minimum, maximum)
	}
	return nil
}

func validateServerResourceLimits(cfg *config.ServerConfig) error {
	checks := []struct {
		name  string
		value int
		min   int
		max   int
	}{
		{"server.channel_size", cfg.ChannelSize, 1, maxConfigChannelSize},
		{"server.keepalive_period", cfg.Keepalive, 1, maxConfigKeepaliveSeconds},
		{"server.heartbeat", cfg.Heartbeat, 1, maxConfigHeartbeatSeconds},
		{"server.mux_con", cfg.MuxCon, 1, maxConfigMuxConcurrency},
		{"server.mux_framesize", cfg.MaxFrameSize, 512, maxConfigMuxFrameSize},
		{"server.mux_recievebuffer", cfg.MaxReceiveBuffer, 1024, maxConfigMuxBufferBytes},
		{"server.mux_streambuffer", cfg.MaxStreamBuffer, 1024, maxConfigMuxBufferBytes},
		{"server.mss", cfg.MSS, 1, 65535},
		{"server.so_rcvbuf", cfg.SO_RCVBUF, 1, maxConfigSocketBufferBytes},
		{"server.so_sndbuf", cfg.SO_SNDBUF, 1, maxConfigSocketBufferBytes},
	}
	for _, check := range checks {
		min := check.min
		if check.name == "server.mss" || check.name == "server.so_rcvbuf" || check.name == "server.so_sndbuf" {
			if check.value == 0 {
				continue
			}
		}
		if err := validateOptionalLimit(check.name, check.value, min, check.max); err != nil {
			return err
		}
	}
	if cfg.MuxVersion != 0 && (cfg.MuxVersion < 1 || cfg.MuxVersion > 2) {
		return fmt.Errorf("server.mux_version must be 1 or 2")
	}
	if err := validateMuxBufferRelationship("server", cfg.MaxFrameSize, cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer); err != nil {
		return err
	}
	return nil
}

func validateClientResourceLimits(cfg *config.ClientConfig) error {
	checks := []struct {
		name  string
		value int
		min   int
		max   int
	}{
		{"client.connection_pool", cfg.ConnectionPool, 1, maxConfigConnectionPool},
		{"client.retry_interval", cfg.RetryInterval, 1, maxConfigRetrySeconds},
		{"client.keepalive_period", cfg.Keepalive, 1, maxConfigKeepaliveSeconds},
		{"client.dial_timeout", cfg.DialTimeout, 1, maxConfigDialTimeoutSecond},
		{"client.mux_framesize", cfg.MaxFrameSize, 512, maxConfigMuxFrameSize},
		{"client.mux_recievebuffer", cfg.MaxReceiveBuffer, 1024, maxConfigMuxBufferBytes},
		{"client.mux_streambuffer", cfg.MaxStreamBuffer, 1024, maxConfigMuxBufferBytes},
		{"client.mss", cfg.MSS, 1, 65535},
		{"client.so_rcvbuf", cfg.SO_RCVBUF, 1, maxConfigSocketBufferBytes},
		{"client.so_sndbuf", cfg.SO_SNDBUF, 1, maxConfigSocketBufferBytes},
	}
	for _, check := range checks {
		if check.value == 0 && (check.name == "client.mss" || check.name == "client.so_rcvbuf" || check.name == "client.so_sndbuf") {
			continue
		}
		if err := validateOptionalLimit(check.name, check.value, check.min, check.max); err != nil {
			return err
		}
	}
	if cfg.MuxVersion != 0 && (cfg.MuxVersion < 1 || cfg.MuxVersion > 2) {
		return fmt.Errorf("client.mux_version must be 1 or 2")
	}
	if err := validateMuxBufferRelationship("client", cfg.MaxFrameSize, cfg.MaxReceiveBuffer, cfg.MaxStreamBuffer); err != nil {
		return err
	}
	return nil
}

func validateMuxBufferRelationship(role string, frameSize, receiveBuffer, streamBuffer int) error {
	if frameSize > 0 && receiveBuffer > 0 && frameSize > receiveBuffer {
		return fmt.Errorf("%s.mux_framesize must not exceed %s.mux_recievebuffer", role, role)
	}
	if frameSize > 0 && streamBuffer > 0 && frameSize > streamBuffer {
		return fmt.Errorf("%s.mux_framesize must not exceed %s.mux_streambuffer", role, role)
	}
	return nil
}
