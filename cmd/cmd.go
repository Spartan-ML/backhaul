package cmd

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/client"
	"github.com/musix/backhaul/internal/server"
	"github.com/musix/backhaul/internal/utils"
)

var logger = utils.NewLogger("info")

// Run validates and starts one configuration instance. It returns after the
// instance has stopped; callers can therefore serialize config reloads.
func Run(configPath string, ctx context.Context) error {
	cfg, err := loadValidatedConfig(configPath)
	if err != nil {
		return err
	}

	if cfg.Server.BindAddr != "" {
		if cfg.Server.ApplyHostTuning {
			ApplyTCPTuning()
		}
		srv, err := server.NewServerWithRuntime(&cfg.Server, cfg.Runtime, ctx)
		if err != nil {
			return fmt.Errorf("failed to initialize secure server: %w", err)
		}
		srv.Start()
		srv.Stop()
		logger.Info("server shutdown completed")
		return nil
	}

	if cfg.Client.ApplyHostTuning {
		ApplyTCPTuning()
	}
	clnt, err := client.NewClientWithRuntime(&cfg.Client, cfg.Runtime, ctx)
	if err != nil {
		return fmt.Errorf("failed to initialize secure client: %w", err)
	}
	clnt.Start()
	clnt.Stop()
	logger.Info("client shutdown completed")
	return nil
}

// loadConfig parses the TOML file and rejects misspelled or obsolete keys.
func loadConfig(configPath string) (*config.Config, error) {
	var cfg config.Config
	metadata, err := toml.DecodeFile(configPath, &cfg)
	if err != nil {
		return nil, err
	}
	undecoded := metadata.Undecoded()
	if len(undecoded) > 0 {
		keys := make([]string, 0, len(undecoded))
		for _, key := range undecoded {
			keys = append(keys, key.String())
		}
		sort.Strings(keys)
		return nil, fmt.Errorf("unknown configuration keys: %s", strings.Join(keys, ", "))
	}
	return &cfg, nil
}

func loadValidatedConfig(configPath string) (*config.Config, error) {
	cfg, err := loadConfig(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load configuration: %w", err)
	}
	applyDefaults(cfg)
	if err := validateConfig(cfg); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	return cfg, nil
}

// ValidateConfigFile checks TOML structure, resource limits, credentials, and
// TLS/DTLS certificate loading without opening listeners or starting workers.
func ValidateConfigFile(configPath string) error {
	cfg, err := loadValidatedConfig(configPath)
	if err != nil {
		return err
	}
	if cfg.Server.BindAddr != "" {
		instance, err := server.NewServerWithRuntime(&cfg.Server, cfg.Runtime, context.Background())
		if err != nil {
			return fmt.Errorf("server TLS/DTLS configuration: %w", err)
		}
		instance.Stop()
		return nil
	}
	instance, err := client.NewClientWithRuntime(&cfg.Client, cfg.Runtime, context.Background())
	if err != nil {
		return fmt.Errorf("client TLS/DTLS configuration: %w", err)
	}
	instance.Stop()
	return nil
}
