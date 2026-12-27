package cmd

import (
	"context"
	"fmt"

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
	cfg, err := loadConfig(configPath)
	if err != nil {
		return fmt.Errorf("failed to load configuration: %w", err)
	}

	applyDefaults(cfg)
	if err := validateConfig(cfg); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	if cfg.Server.BindAddr != "" {
		if cfg.Server.ApplyHostTuning {
			ApplyTCPTuning()
		}
		srv, err := server.NewServer(&cfg.Server, ctx)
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
	clnt, err := client.NewClient(&cfg.Client, ctx)
	if err != nil {
		return fmt.Errorf("failed to initialize secure client: %w", err)
	}
	clnt.Start()
	clnt.Stop()
	logger.Info("client shutdown completed")
	return nil
}

// loadConfig loads and parses the TOML configuration file.
func loadConfig(configPath string) (*config.Config, error) {
	var cfg config.Config
	if _, err := toml.DecodeFile(configPath, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
