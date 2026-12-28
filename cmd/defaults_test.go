package cmd

import (
	"testing"

	"github.com/musix/backhaul/config"
)

func TestApplyDefaults(t *testing.T) {
	cfg := &config.Config{}
	applyDefaults(cfg)

	checks := []struct {
		name string
		got  int
		want int
	}{
		{"server channel size", cfg.Server.ChannelSize, defaultChannelSize},
		{"client retry interval", cfg.Client.RetryInterval, defaultRetryInterval},
		{"client connection pool", cfg.Client.ConnectionPool, defaultConnectionPool},
		{"server mux session", cfg.Server.MuxSession, defaultMuxSession},
		{"client mux session", cfg.Client.MuxSession, defaultMuxSession},
		{"server keepalive", cfg.Server.Keepalive, defaultKeepAlive},
		{"client keepalive", cfg.Client.Keepalive, defaultKeepAlive},
		{"server mux version", cfg.Server.MuxVersion, defaultMuxVersion},
		{"client mux version", cfg.Client.MuxVersion, defaultMuxVersion},
		{"server max frame size", cfg.Server.MaxFrameSize, defaultMaxFrameSize},
		{"client max frame size", cfg.Client.MaxFrameSize, defaultMaxFrameSize},
		{"server max receive buffer", cfg.Server.MaxReceiveBuffer, defaultMaxReceiveBuffer},
		{"client max receive buffer", cfg.Client.MaxReceiveBuffer, defaultMaxReceiveBuffer},
		{"server max stream buffer", cfg.Server.MaxStreamBuffer, defaultMaxStreamBuffer},
		{"client max stream buffer", cfg.Client.MaxStreamBuffer, defaultMaxStreamBuffer},
		{"server heartbeat", cfg.Server.Heartbeat, deafultHeartbeat},
		{"client dial timeout", cfg.Client.DialTimeout, defaultDialTimeout},
		{"server mux concurrency", cfg.Server.MuxCon, defaultMuxCon},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			if check.got != check.want {
				t.Fatalf("got %d, want %d", check.got, check.want)
			}
		})
	}

	if cfg.Server.LogLevel != defaultLogLevel {
		t.Errorf("server log level = %q, want %q", cfg.Server.LogLevel, defaultLogLevel)
	}
	if cfg.Client.LogLevel != defaultLogLevel {
		t.Errorf("client log level = %q, want %q", cfg.Client.LogLevel, defaultLogLevel)
	}
	if cfg.Server.SnifferLog != defaultSnifferLog || cfg.Client.SnifferLog != defaultSnifferLog {
		t.Errorf("sniffer log defaults = (%q, %q), want %q", cfg.Server.SnifferLog, cfg.Client.SnifferLog, defaultSnifferLog)
	}
}

func TestApplyDefaultsPreservesConfiguredValues(t *testing.T) {
	cfg := &config.Config{
		Server: config.ServerConfig{
			Token: "server-secret", ChannelSize: 64, LogLevel: "debug",
			Keepalive: 30, MuxVersion: 2, MaxFrameSize: 4096,
		},
		Client: config.ClientConfig{
			Token: "client-secret", RetryInterval: 7, ConnectionPool: 3,
			LogLevel: "warn", Keepalive: 45, MuxVersion: 2, MaxFrameSize: 8192,
		},
	}
	applyDefaults(cfg)

	if cfg.Server.Token != "server-secret" || cfg.Client.Token != "client-secret" {
		t.Fatal("configured tokens were overwritten")
	}
	if cfg.Server.ChannelSize != 64 || cfg.Server.LogLevel != "debug" ||
		cfg.Server.Keepalive != 30 || cfg.Server.MuxVersion != 2 || cfg.Server.MaxFrameSize != 4096 {
		t.Fatalf("server values changed unexpectedly: %+v", cfg.Server)
	}
	if cfg.Client.RetryInterval != 7 || cfg.Client.ConnectionPool != 3 ||
		cfg.Client.LogLevel != "warn" || cfg.Client.Keepalive != 45 ||
		cfg.Client.MuxVersion != 2 || cfg.Client.MaxFrameSize != 8192 {
		t.Fatalf("client values changed unexpectedly: %+v", cfg.Client)
	}
}


func TestApplyDefaultsDoesNotMaskUnsupportedMuxVersion(t *testing.T) {
	cfg := validServerConfig()
	cfg.Server.MuxVersion = 3
	applyDefaults(cfg)
	if cfg.Server.MuxVersion != 3 {
		t.Fatalf("unsupported MUX version was silently replaced with %d", cfg.Server.MuxVersion)
	}
	if err := validateConfig(cfg); err == nil {
		t.Fatal("unsupported MUX version passed validation")
	}
}
