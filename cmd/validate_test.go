package cmd

import (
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
