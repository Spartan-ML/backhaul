package cmd

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/security"
)

func validateConfig(cfg *config.Config) error {
	isServer := strings.TrimSpace(cfg.Server.BindAddr) != ""
	isClient := strings.TrimSpace(cfg.Client.RemoteAddr) != ""
	if isServer == isClient {
		return fmt.Errorf("configure exactly one of [server] bind_addr or [client] remote_addr")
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
	return nil
}

func validateMonitoringPort(port int) error {
	if port < 0 || port > 65535 {
		return fmt.Errorf("must be between 0 and 65535 (0 disables the monitoring interface)")
	}
	return nil
}

func validateListenAddress(address string) error {
	_, portText, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("must be host:port (including brackets around IPv6 literals): %w", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}
	return nil
}

const maxPortRangeSize = 4096

func validatePortMappings(mappings []string) error {
	for i, mapping := range mappings {
		mapping = strings.TrimSpace(mapping)
		parts := strings.Split(mapping, "=")
		if len(parts) < 1 || len(parts) > 2 || strings.TrimSpace(parts[0]) == "" {
			return fmt.Errorf("mapping %d %q must use local=remote or local-port syntax", i, mapping)
		}

		local := strings.TrimSpace(parts[0])
		remote := local
		if len(parts) == 2 {
			remote = strings.TrimSpace(parts[1])
			if remote == "" {
				return fmt.Errorf("mapping %d %q has an empty remote target", i, mapping)
			}
		}

		if len(parts) == 1 {
			// Bare mappings are intentionally limited to numeric ports and
			// numeric ranges; local bind addresses require an explicit target.
			if strings.Contains(local, "-") {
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
				if end-start+1 > maxPortRangeSize {
					return fmt.Errorf("mapping %d expands to more than %d listeners", i, maxPortRangeSize)
				}
			} else if _, err := parsePort(local); err != nil {
				return fmt.Errorf("mapping %d local port: %w", i, err)
			}
		} else if strings.Contains(local, "-") && !strings.Contains(local, ":") {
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
			if end-start+1 > maxPortRangeSize {
				return fmt.Errorf("mapping %d expands to more than %d listeners", i, maxPortRangeSize)
			}
		} else if _, err := strconv.Atoi(local); err == nil {
			if _, err := parsePort(local); err != nil {
				return fmt.Errorf("mapping %d local port: %w", i, err)
			}
		} else {
			if err := validateListenAddress(local); err != nil {
				return fmt.Errorf("mapping %d local address: %w", i, err)
			}
		}

		if len(parts) == 2 {
			if err := validateRemoteTarget(remote); err != nil {
				return fmt.Errorf("mapping %d remote target: %w", i, err)
			}
		}
	}
	return nil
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
	if host == "" {
		return fmt.Errorf("host must not be empty")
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
