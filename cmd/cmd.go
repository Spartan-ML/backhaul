package cmd

import (
	"context"

	"github.com/musix/backhaul/config"
	"github.com/musix/backhaul/internal/client"

	"github.com/musix/backhaul/internal/server"
	"github.com/musix/backhaul/internal/utils"

	"github.com/BurntSushi/toml"
)

var (
	logger = utils.NewLogger("info")
)

func Run(configPath string, ctx context.Context) {
	// Load and parse the configuration file
	cfg, err := loadConfig(configPath)
	if err != nil {
		logger.Fatalf("failed to load configuration: %v", err)
	}

	// Apply defaults and validate credentials before opening any listener.
	applyDefaults(cfg)
	if err := validateConfig(cfg); err != nil {
		logger.Errorf("invalid configuration: %v", err)
		return
	}

	// Determine whether to run as a server or client.
	if cfg.Server.BindAddr != "" {
		// Apply temporary TCP optimizations at startup
		if !cfg.Server.SkipOptz {
			ApplyTCPTuning()
		}

		srv, err := server.NewServer(&cfg.Server, ctx)
		if err != nil {
			logger.Errorf("failed to initialize secure server: %v", err)
			return
		}
		go srv.Start()

		// Wait for shutdown signal
		<-ctx.Done()
		srv.Stop()
		logger.Println("shutting down server...")
	} else {
		// Apply temporary TCP optimizations at startup
		if !cfg.Client.SkipOptz {
			ApplyTCPTuning()
		}

		clnt, err := client.NewClient(&cfg.Client, ctx)
		if err != nil {
			logger.Errorf("failed to initialize secure client: %v", err)
			return
		}
		go clnt.Start()

		// Wait for shutdown signal
		<-ctx.Done()
		clnt.Stop()
		logger.Println("shutting down client...")

	}
}

// loadConfig loads and parses the TOML configuration file.
func loadConfig(configPath string) (*config.Config, error) {
	var cfg config.Config
	if _, err := toml.DecodeFile(configPath, &cfg); err != nil {
		return &cfg, err
	}
	return &cfg, nil
}
