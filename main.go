package main

import (
	"context"
	"crypto/sha256"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/musix/backhaul/cmd"
	"github.com/musix/backhaul/internal/utils"
)

var logger = utils.NewLogger("info")

const version = "v0.7.2"

func main() {
	configPath := flag.String("c", "", "path to the configuration file (TOML format)")
	showVersion := flag.Bool("v", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(version)
		return
	}
	if *configPath == "" {
		logger.Fatalf("Usage: %s -c /path/to/config.toml", flag.CommandLine.Name())
	}

	absPath, err := filepath.Abs(*configPath)
	if err != nil {
		logger.Fatalf("resolve configuration path: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runConfigManager(ctx, absPath, 2*time.Second, cmd.Run); err != nil {
		logger.Fatalf("configuration manager: %v", err)
	}
}

// runConfigManager serializes config reloads: the previous instance must return
// before a replacement starts. This prevents overlapping listeners and mutable
// package-global contexts during repeated file changes.
func runConfigManager(ctx context.Context, configPath string, interval time.Duration, run func(string, context.Context) error) error {
	lastFingerprint, err := getConfigFingerprint(configPath)
	if err != nil {
		return fmt.Errorf("read initial configuration snapshot: %w", err)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var instanceCancel context.CancelFunc
	var instanceDone <-chan error
	startInstance := func() {
		instanceCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		instanceCancel = cancel
		instanceDone = done
		go func() {
			done <- run(configPath, instanceCtx)
		}()
	}
	startInstance()

	for {
		select {
		case <-ctx.Done():
			if instanceCancel != nil {
				instanceCancel()
			}
			if instanceDone != nil {
				<-instanceDone
			}
			return nil

		case runErr := <-instanceDone:
			instanceDone = nil
			instanceCancel = nil
			if runErr != nil {
				logger.Errorf("configuration instance stopped: %v; waiting for a configuration change", runErr)
			} else if ctx.Err() == nil {
				logger.Warn("configuration instance stopped unexpectedly; waiting for a configuration change")
			}

		case <-ticker.C:
			fingerprint, err := getConfigFingerprint(configPath)
			if err != nil {
				logger.Errorf("read configuration snapshot: %v", err)
				continue
			}
			if fingerprint == lastFingerprint {
				continue
			}

			logger.Info("configuration changed; stopping the current instance before reloading")
			if instanceCancel != nil {
				instanceCancel()
				select {
				case <-instanceDone:
				case <-ctx.Done():
					// The active instance has already been cancelled. Wait for its
					// cleanup before returning so shutdown never abandons workers.
					<-instanceDone
					return nil
				}
				instanceCancel = nil
				instanceDone = nil
			}

			lastFingerprint = fingerprint
			if ctx.Err() == nil {
				startInstance()
			}
		}
	}
}

func getConfigFingerprint(file string) ([32]byte, error) {
	absPath, err := filepath.Abs(file)
	if err != nil {
		return [32]byte{}, err
	}
	contents, err := os.ReadFile(absPath)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(contents), nil
}
