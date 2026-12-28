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

	if err := runConfigManagerWithValidation(ctx, absPath, 2*time.Second, cmd.Run, cmd.ValidateConfigFile); err != nil {
		logger.Fatalf("configuration manager: %v", err)
	}
}

// runConfigManager serializes config reloads: the previous instance must return
// before a replacement starts. This prevents overlapping listeners and mutable
// package-global contexts during repeated file changes.
func runConfigManager(ctx context.Context, configPath string, interval time.Duration, run func(string, context.Context) error) error {
	return runConfigManagerWithValidation(ctx, configPath, interval, run, nil)
}

// runConfigManagerWithValidation validates a stable immutable snapshot before
// stopping the active instance. Rejected edits leave the last-known-good
// instance running; a quick startup failure rolls back to the prior snapshot.
func runConfigManagerWithValidation(
	ctx context.Context,
	configPath string,
	interval time.Duration,
	run func(string, context.Context) error,
	validate func(string) error,
) error {
	initialContents, initialFingerprint, err := readConfigContents(configPath)
	if err != nil {
		return fmt.Errorf("read initial configuration snapshot: %w", err)
	}
	initialSnapshot, err := writeConfigSnapshot(configPath, initialContents)
	if err != nil {
		return fmt.Errorf("create initial configuration snapshot: %w", err)
	}
	if validate != nil {
		if err := validate(initialSnapshot); err != nil {
			_ = os.Remove(initialSnapshot)
			return fmt.Errorf("initial configuration validation failed: %w", err)
		}
	}

	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var instanceCancel context.CancelFunc
	var instanceDone <-chan error
	var instanceStarted time.Time
	startInstance := func(snapshotPath string) {
		instanceCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		instanceCancel = cancel
		instanceDone = done
		instanceStarted = time.Now()
		go func() {
			runErr := run(snapshotPath, instanceCtx)
			_ = os.Remove(snapshotPath)
			done <- runErr
		}()
	}
	startInstance(initialSnapshot)

	lastGoodFingerprint := initialFingerprint
	lastGoodContents := append([]byte(nil), initialContents...)
	var rollbackContents []byte
	var pendingFingerprint [32]byte
	var pendingContents []byte
	pending := false
	var rejectedFingerprint [32]byte
	rejected := false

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
				logger.Errorf("configuration instance stopped: %v", runErr)
			} else if ctx.Err() == nil {
				logger.Warn("configuration instance stopped unexpectedly")
			}
			rolledBack := false
			// If a newly accepted configuration fails immediately during startup,
			// restore the previously validated configuration once.
			if ctx.Err() == nil && runErr != nil && rollbackContents != nil && time.Since(instanceStarted) < 10*time.Second {
				failedFingerprint := lastGoodFingerprint
				rejectedFingerprint = failedFingerprint
				rejected = true
				lastGoodContents = append([]byte(nil), rollbackContents...)
				lastGoodFingerprint = sha256.Sum256(lastGoodContents)
				rollbackContents = nil
				rollbackPath, writeErr := writeConfigSnapshot(configPath, lastGoodContents)
				if writeErr != nil {
					logger.Errorf("cannot restore last-known-good configuration: %v", writeErr)
					continue
				}
				logger.Warn("new configuration failed during startup; restoring the last-known-good configuration")
				startInstance(rollbackPath)
				rolledBack = true
			}
			if ctx.Err() == nil && runErr != nil && !rolledBack {
				logger.Warn("waiting for a valid configuration change before restarting")
			}

		case <-ticker.C:
			if rollbackContents != nil && time.Since(instanceStarted) >= 10*time.Second {
				rollbackContents = nil
			}
			contents, fingerprint, readErr := readConfigContents(configPath)
			if readErr != nil {
				logger.Errorf("read configuration snapshot: %v", readErr)
				continue
			}
			if fingerprint == lastGoodFingerprint {
				pending = false
				continue
			}
			if rejected && fingerprint == rejectedFingerprint {
				pending = false
				continue
			}
			if !pending || fingerprint != pendingFingerprint {
				pendingFingerprint = fingerprint
				pendingContents = append(pendingContents[:0], contents...)
				pending = true
				continue
			}
			// The same file content was observed in consecutive polling cycles.
			// Validate precisely the bytes that will be passed to the new instance.
			snapshotPath, writeErr := writeConfigSnapshot(configPath, pendingContents)
			if writeErr != nil {
				logger.Errorf("create candidate configuration snapshot: %v", writeErr)
				pending = false
				continue
			}
			if validate != nil {
				if validationErr := validate(snapshotPath); validationErr != nil {
					logger.Errorf("configuration change rejected; continuing with last-known-good settings: %v", validationErr)
					_ = os.Remove(snapshotPath)
					rejectedFingerprint = fingerprint
					rejected = true
					pending = false
					continue
				}
			}

			logger.Info("validated configuration change; replacing the active instance")
			if instanceCancel != nil {
				instanceCancel()
				select {
				case <-instanceDone:
				case <-ctx.Done():
					_ = os.Remove(snapshotPath)
					<-instanceDone
					return nil
				}
				instanceCancel = nil
				instanceDone = nil
			}

			rollbackContents = append([]byte(nil), lastGoodContents...)
			lastGoodContents = append([]byte(nil), pendingContents...)
			lastGoodFingerprint = fingerprint
			rejected = false
			pending = false
			if ctx.Err() == nil {
				startInstance(snapshotPath)
			} else {
				_ = os.Remove(snapshotPath)
				return nil
			}
		}
	}
}

func readConfigContents(configPath string) ([]byte, [32]byte, error) {
	absPath, err := filepath.Abs(configPath)
	if err != nil {
		return nil, [32]byte{}, err
	}
	contents, err := os.ReadFile(absPath)
	if err != nil {
		return nil, [32]byte{}, err
	}
	return contents, sha256.Sum256(contents), nil
}

func writeConfigSnapshot(_ string, contents []byte) (string, error) {
	// Keep snapshots in the system temporary directory. Configuration
	// directories such as /etc/backhaul are commonly read-only to the service
	// account and must not need write access for safe reloads.
	temp, err := os.CreateTemp("", ".backhaul-config-*.toml")
	if err != nil {
		return "", err
	}
	path := temp.Name()
	cleanup := func(err error) (string, error) {
		_ = temp.Close()
		_ = os.Remove(path)
		return "", err
	}
	if err := temp.Chmod(0600); err != nil {
		return cleanup(err)
	}
	if _, err := temp.Write(contents); err != nil {
		return cleanup(err)
	}
	if err := temp.Sync(); err != nil {
		return cleanup(err)
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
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
