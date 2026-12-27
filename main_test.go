package main

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunConfigManagerSerializesReloads(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "backhaul.toml")
	if err := os.WriteFile(configPath, []byte("version = 1\n"), 0600); err != nil {
		t.Fatal(err)
	}

	var active atomic.Int32
	var overlapping atomic.Int32
	var starts atomic.Int32
	started := make(chan struct{}, 4)
	run := func(_ string, ctx context.Context) error {
		if active.Add(1) != 1 {
			overlapping.Add(1)
		}
		starts.Add(1)
		started <- struct{}{}
		<-ctx.Done()
		active.Add(-1)
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runConfigManager(ctx, configPath, 10*time.Millisecond, run)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("initial configuration instance did not start")
	}

	if err := os.WriteFile(configPath, []byte("version = 2\n"), 0600); err != nil {
		cancel()
		t.Fatal(err)
	}
	originalInfo, err := os.Stat(configPath)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := os.Chtimes(configPath, originalInfo.ModTime(), originalInfo.ModTime()); err != nil {
		cancel()
		t.Fatal(err)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("reloaded configuration instance did not start")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("configuration manager returned an error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("configuration manager did not wait for shutdown")
	}

	if got := overlapping.Load(); got != 0 {
		t.Fatalf("configuration instances overlapped %d times", got)
	}
	if got := starts.Load(); got != 2 {
		t.Fatalf("configuration runner started %d times, want 2", got)
	}
	if got := active.Load(); got != 0 {
		t.Fatalf("%d configuration instances remained active after shutdown", got)
	}
}
