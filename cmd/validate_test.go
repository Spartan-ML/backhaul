package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"

	"github.com/musix/backhaul/config"
)

func validServerConfig() *config.Config {
	return &config.Config{Server: config.ServerConfig{
		BindAddr:        ":3080",
		Transport:       config.TCP,
		Token:           "a-strong-application-secret-with-more-than-32-bytes",
		TLSCertFile:     "/etc/backhaul/server.crt",
		TLSKeyFile:      "/etc/backhaul/server.key",
		TLSClientCAFile: "/etc/backhaul/ca.crt",
	}}
}

func validClientConfig() *config.Config {
	return &config.Config{Client: config.ClientConfig{
		RemoteAddr:  "tunnel.example.test:3080",
		Transport:   config.TCP,
		Token:       "a-strong-application-secret-with-more-than-32-bytes",
		TLSCertFile: "/etc/backhaul/client.crt",
		TLSKeyFile:  "/etc/backhaul/client.key",
		TLSCAFile:   "/etc/backhaul/ca.crt",
	}}
}

func TestValidateConfigAcceptsMutualTLSRoles(t *testing.T) {
	if err := validateConfig(validServerConfig()); err != nil {
		t.Fatalf("valid server configuration rejected: %v", err)
	}
	if err := validateConfig(validClientConfig()); err != nil {
		t.Fatalf("valid client configuration rejected: %v", err)
	}
}

func TestValidateConfigRejectsMissingCredentials(t *testing.T) {
	cfg := validServerConfig()
	cfg.Server.Token = ""
	if err := validateConfig(cfg); err == nil {
		t.Fatal("server configuration without an application token was accepted")
	}

	cfg = validServerConfig()
	cfg.Server.TLSClientCAFile = ""
	if err := validateConfig(cfg); err == nil {
		t.Fatal("server configuration without a client CA was accepted")
	}

	cfg = validClientConfig()
	cfg.Client.TLSCAFile = ""
	if err := validateConfig(cfg); err == nil {
		t.Fatal("client configuration without a server CA was accepted")
	}
}

func TestValidateConfigLoadsTokenFromEnvironment(t *testing.T) {
	const secret = "a-strong-application-secret-with-more-than-32-bytes"
	t.Setenv("BACKHAUL_TEST_TOKEN", secret)
	cfg := validServerConfig()
	cfg.Server.Token = ""
	cfg.Server.TokenEnv = "BACKHAUL_TEST_TOKEN"

	if err := validateConfig(cfg); err != nil {
		t.Fatalf("configuration using token_env rejected: %v", err)
	}
	if cfg.Server.Token != secret {
		t.Fatal("token_env was not resolved into the runtime configuration")
	}
}

func TestValidateConfigRejectsShortTokenAndAmbiguousRole(t *testing.T) {
	cfg := validServerConfig()
	cfg.Server.Token = "too-short"
	if err := validateConfig(cfg); err == nil {
		t.Fatal("short application token was accepted")
	}

	cfg = validServerConfig()
	cfg.Client = validClientConfig().Client
	if err := validateConfig(cfg); err == nil {
		t.Fatal("configuration with both client and server roles was accepted")
	}
}

func TestValidateConfigRejectsTokenAndTokenEnvTogether(t *testing.T) {
	cfg := validClientConfig()
	cfg.Client.TokenEnv = "BACKHAUL_TEST_TOKEN"
	if err := validateConfig(cfg); err == nil {
		t.Fatal("configuration with token and token_env was accepted")
	}
}

func TestExampleConfigurationsParseAndValidate(t *testing.T) {
	const secret = "a-strong-application-secret-with-more-than-32-bytes"
	t.Setenv("BACKHAUL_TOKEN", secret)

	for _, name := range []string{
		"server.toml",
		"client.toml",
		"server-udp.toml",
		"client-udp.toml",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join("..", "examples", name)
			var cfg config.Config
			if _, err := toml.DecodeFile(path, &cfg); err != nil {
				t.Fatalf("decode example: %v", err)
			}
			if err := validateConfig(&cfg); err != nil {
				t.Fatalf("validate example: %v", err)
			}
		})
	}
}

func TestValidateConfigRejectsOversizedOrUnsafeToken(t *testing.T) {
	cfg := validServerConfig()
	cfg.Server.Token = strings.Repeat("a", 1025)
	if err := validateConfig(cfg); err == nil {
		t.Fatal("oversized application token was accepted")
	}

	cfg = validServerConfig()
	cfg.Server.Token = "valid-prefix\r\nInjected: header"
	if err := validateConfig(cfg); err == nil {
		t.Fatal("application token containing control characters was accepted")
	}
}

func TestValidatePortMappings(t *testing.T) {
	valid := []string{
		"443",
		"1000-1010",
		"443-600=5201",
		"443=127.0.0.1:443",
		"8443=example.test:443",
		"443=[2001:db8::1]:443",
		"127.0.0.1:8080=localhost:80",
		"9000-9010=127.0.0.1:9000",
	}
	for _, mapping := range valid {
		t.Run(mapping, func(t *testing.T) {
			if err := validatePortMappings([]string{mapping}); err != nil {
				t.Fatalf("valid mapping rejected: %v", err)
			}
		})
	}

	invalid := []string{
		"",
		"0",
		"65536",
		"10-0",
		"100-99",
		"443=",
		"443=example.test:",
		"443=2001:db8::1:443",
		"localhost:bad=127.0.0.1:80",
		"1=127.0.0.1:65536",
		"443=one=two",
	}
	for _, mapping := range invalid {
		t.Run("reject_"+mapping, func(t *testing.T) {
			if err := validatePortMappings([]string{mapping}); err == nil {
				t.Fatalf("invalid mapping %q was accepted", mapping)
			}
		})
	}
}

func TestValidateConfigRejectsUnsupportedServerOptions(t *testing.T) {
	cfg := validServerConfig()
	cfg.Server.Transport = config.WS
	cfg.Server.AcceptUDP = true
	if err := validateConfig(cfg); err == nil {
		t.Fatal("accept_udp was accepted for WebSocket transport")
	}

	cfg = validServerConfig()
	cfg.Server.Transport = config.WS
	cfg.Server.ProxyProtocol = true
	if err := validateConfig(cfg); err == nil {
		t.Fatal("proxy_protocol was accepted for WebSocket transport")
	}
}

func TestValidateConfigChecksMonitoringPorts(t *testing.T) {
	for _, port := range []int{-1, 65536} {
		cfg := validServerConfig()
		cfg.Server.WebPort = port
		if err := validateConfig(cfg); err == nil {
			t.Fatalf("invalid server web_port %d was accepted", port)
		}

		client := validClientConfig()
		client.Client.WebPort = port
		if err := validateConfig(client); err == nil {
			t.Fatalf("invalid client web_port %d was accepted", port)
		}
	}

	cfg := validServerConfig()
	cfg.Server.WebPort = 0
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("web_port=0 should disable monitoring: %v", err)
	}
}

func TestValidateClientRemoteAddressRequiresHost(t *testing.T) {
	cfg := validClientConfig()
	cfg.Client.RemoteAddr = ":3080"
	if err := validateConfig(cfg); err == nil {
		t.Fatal("client remote_addr with an empty host was accepted")
	}
}

func TestValidateClientEdgeIP(t *testing.T) {
	cfg := validClientConfig()
	cfg.Client.Transport = config.WSS
	cfg.Client.EdgeIP = "2001:db8::10"
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("valid IPv6 edge_ip was rejected: %v", err)
	}

	cfg.Client.EdgeIP = "not-an-ip"
	if err := validateConfig(cfg); err == nil {
		t.Fatal("invalid edge_ip was accepted")
	}

	cfg = validClientConfig()
	cfg.Client.EdgeIP = "192.0.2.10"
	if err := validateConfig(cfg); err == nil {
		t.Fatal("edge_ip was accepted for TCP transport")
	}
}

func TestValidatePortMappingsRejectsUnparseableBareBindAddress(t *testing.T) {
	if err := validatePortMappings([]string{"127.0.0.1:443"}); err == nil {
		t.Fatal("bare bind address without an explicit remote target was accepted")
	}
}

func TestValidatePortMappingsLimitsExpandedRanges(t *testing.T) {
	if err := validatePortMappings([]string{"1-4096"}); err != nil {
		t.Fatalf("maximum supported port range was rejected: %v", err)
	}
	if err := validatePortMappings([]string{"1-4097"}); err == nil {
		t.Fatal("port range larger than the listener limit was accepted")
	}
	if err := validatePortMappings([]string{"my-proxy-host:443=127.0.0.1:443"}); err != nil {
		t.Fatalf("hyphenated local host was misinterpreted as a port range: %v", err)
	}
}

func TestValidatePortMappingsEnforcesCumulativeListenerLimit(t *testing.T) {
	if err := validatePortMappings([]string{"1-3000", "3001-4096"}); err != nil {
		t.Fatalf("combined listener range at the limit was rejected: %v", err)
	}
	if err := validatePortMappings([]string{"1-3000", "3001-5000"}); err == nil {
		t.Fatal("combined port ranges exceeding the listener budget were accepted")
	}
}

func TestValidateConfigRejectsUnsafeResourceLimits(t *testing.T) {
	clientCases := []struct {
		name string
		set  func(*config.ClientConfig)
	}{
		{"connection pool", func(cfg *config.ClientConfig) { cfg.ConnectionPool = maxConfigConnectionPool + 1 }},
		{"dial timeout", func(cfg *config.ClientConfig) { cfg.DialTimeout = maxConfigDialTimeoutSecond + 1 }},
		{"mux receive buffer", func(cfg *config.ClientConfig) { cfg.MaxReceiveBuffer = maxConfigMuxBufferBytes + 1 }},
		{"socket send buffer", func(cfg *config.ClientConfig) { cfg.SO_SNDBUF = maxConfigSocketBufferBytes + 1 }},
		{"mux frame size", func(cfg *config.ClientConfig) { cfg.MaxFrameSize = maxConfigMuxFrameSize + 1 }},
	}
	for _, test := range clientCases {
		t.Run("client_"+test.name, func(t *testing.T) {
			cfg := validClientConfig()
			test.set(&cfg.Client)
			if err := validateConfig(cfg); err == nil {
				t.Fatal("unsafe client resource limit was accepted")
			}
		})
	}

	serverCases := []struct {
		name string
		set  func(*config.ServerConfig)
	}{
		{"channel size", func(cfg *config.ServerConfig) { cfg.ChannelSize = maxConfigChannelSize + 1 }},
		{"heartbeat", func(cfg *config.ServerConfig) { cfg.Heartbeat = maxConfigHeartbeatSeconds + 1 }},
		{"mux concurrency", func(cfg *config.ServerConfig) { cfg.MuxCon = maxConfigMuxConcurrency + 1 }},
		{"mux stream buffer", func(cfg *config.ServerConfig) { cfg.MaxStreamBuffer = maxConfigMuxBufferBytes + 1 }},
		{"socket receive buffer", func(cfg *config.ServerConfig) { cfg.SO_RCVBUF = maxConfigSocketBufferBytes + 1 }},
	}
	for _, test := range serverCases {
		t.Run("server_"+test.name, func(t *testing.T) {
			cfg := validServerConfig()
			test.set(&cfg.Server)
			if err := validateConfig(cfg); err == nil {
				t.Fatal("unsafe server resource limit was accepted")
			}
		})
	}
}

func TestValidateConfigAcceptsResourceLimitsAtCaps(t *testing.T) {
	client := validClientConfig()
	client.Client.ConnectionPool = maxConfigConnectionPool
	client.Client.DialTimeout = maxConfigDialTimeoutSecond
	client.Client.MaxReceiveBuffer = maxConfigMuxBufferBytes
	if err := validateConfig(client); err != nil {
		t.Fatalf("client values at supported limits were rejected: %v", err)
	}

	server := validServerConfig()
	server.Server.ChannelSize = maxConfigChannelSize
	server.Server.MuxCon = maxConfigMuxConcurrency
	server.Server.MaxStreamBuffer = maxConfigMuxBufferBytes
	if err := validateConfig(server); err != nil {
		t.Fatalf("server values at supported limits were rejected: %v", err)
	}
}

func TestLoadConfigRejectsUnknownTOMLKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backhaul.toml")
	contents := "[client]\nremote_addr = \"127.0.0.1:3080\"\ntranspot = \"tcp\"\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), "transpot") {
		t.Fatalf("loadConfig error = %v, want unknown key transpot", err)
	}
}

func TestLoadConfigAcceptsKnownTOMLKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backhaul.toml")
	contents := "[client]\nremote_addr = \"127.0.0.1:3080\"\nremote_addrs = [\"127.0.0.1:3081\"]\ntransport = \"tcp\"\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(path); err != nil {
		t.Fatalf("known configuration keys were rejected: %v", err)
	}
}

func TestValidateRuntimeAdaptivePolicy(t *testing.T) {
	cfg := validClientConfig()
	cfg.Runtime.Adaptive = true
	cfg.Runtime.Profile = "latency"
	cfg.Runtime.MinPoolTarget = 2
	cfg.Runtime.MaxPoolTarget = 16
	cfg.Runtime.MinRetryInterval = 1
	cfg.Runtime.MaxRetryInterval = 30
	cfg.Runtime.MinKeepAlive = 10
	cfg.Runtime.MaxKeepAlive = 600
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("valid adaptive runtime policy rejected: %v", err)
	}

	invalid := []struct {
		name string
		edit func(*config.Config)
	}{
		{"unsupported profile", func(cfg *config.Config) { cfg.Runtime.Profile = "unbounded" }},
		{"pool maximum", func(cfg *config.Config) { cfg.Runtime.MaxPoolTarget = maxConfigConnectionPool + 1 }},
		{"pool excludes initial target", func(cfg *config.Config) { cfg.Runtime.MaxPoolTarget = 4 }},
		{"retry bounds", func(cfg *config.Config) { cfg.Runtime.MinRetryInterval = 30; cfg.Runtime.MaxRetryInterval = 10 }},
		{"keepalive bounds", func(cfg *config.Config) { cfg.Runtime.MinKeepAlive = 600; cfg.Runtime.MaxKeepAlive = 60 }},
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			cfg := validClientConfig()
			cfg.Runtime.Adaptive = true
			test.edit(cfg)
			if err := validateConfig(cfg); err == nil {
				t.Fatal("invalid adaptive runtime policy was accepted")
			}
		})
	}
}

func TestValidateRuntimeSocketBufferBounds(t *testing.T) {
	base := validClientConfig()
	base.Runtime.MinSocketBufferSize = 64 << 10
	base.Runtime.MaxSocketBufferSize = 8 << 20
	if err := validateConfig(base); err != nil {
		t.Fatalf("valid runtime socket-buffer bounds rejected: %v", err)
	}

	tests := []struct {
		name string
		min  int
		max  int
	}{
		{name: "minimum below one kibibyte", min: 512, max: 8 << 20},
		{name: "maximum below minimum", min: 2 << 20, max: 1 << 20},
		{name: "maximum above supported cap", min: 64 << 10, max: maxConfigSocketBufferBytes + 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := validClientConfig()
			cfg.Runtime.MinSocketBufferSize = test.min
			cfg.Runtime.MaxSocketBufferSize = test.max
			if err := validateConfig(cfg); err == nil {
				t.Fatal("invalid runtime socket-buffer bounds were accepted")
			}
		})
	}
}

func TestValidateServerRuntimeHeartbeatBounds(t *testing.T) {
	cfg := validServerConfig()
	cfg.Runtime.MinHeartbeat = 30
	cfg.Runtime.MaxHeartbeat = 60
	cfg.Server.Heartbeat = 40
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("valid server heartbeat policy rejected: %v", err)
	}

	cfg.Server.Heartbeat = 20
	if err := validateConfig(cfg); err == nil {
		t.Fatal("server heartbeat outside runtime bounds was accepted")
	}
}

func TestValidateClientRemoteEndpoints(t *testing.T) {
	cfg := validClientConfig()
	cfg.Client.RemoteAddrs = []string{"backup.example.test:3080", "third.example.test:3080"}
	cfg.Client.TLSServerName = "tunnel.example.test"
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("valid multi-endpoint client configuration rejected: %v", err)
	}

	cfg = validClientConfig()
	cfg.Client.RemoteAddrs = []string{"backup.example.test:3080"}
	if err := validateConfig(cfg); err == nil {
		t.Fatal("different endpoint hostnames without tls_server_name were accepted")
	}

	cfg = validClientConfig()
	cfg.Client.RemoteAddrs = []string{"tunnel.example.test:3080"}
	if err := validateConfig(cfg); err == nil {
		t.Fatal("duplicate remote endpoint was accepted")
	}

	cfg = validClientConfig()
	cfg.Client.RemoteAddr = ""
	cfg.Client.RemoteAddrs = []string{"backup.example.test:3080"}
	cfg.Client.TLSServerName = "backup.example.test"
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("remote_addrs-only client configuration rejected: %v", err)
	}
	if cfg.Client.RemoteAddr != "backup.example.test:3080" {
		t.Fatalf("primary endpoint = %q, want first remote_addrs entry", cfg.Client.RemoteAddr)
	}

	cfg = validClientConfig()
	cfg.Client.RemoteAddrs = []string{"tunnel.example.test:3081"}
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("same-host fallback without tls_server_name rejected: %v", err)
	}

	cfg = validClientConfig()
	cfg.Client.RemoteAddrs = make([]string, maxClientRemoteEndpoints)
	for i := range cfg.Client.RemoteAddrs {
		cfg.Client.RemoteAddrs[i] = fmt.Sprintf("backup-%d.example.test:3080", i)
	}
	cfg.Client.TLSServerName = "tunnel.example.test"
	if err := validateConfig(cfg); err == nil {
		t.Fatal("more than the supported total endpoint count was accepted")
	}
}
