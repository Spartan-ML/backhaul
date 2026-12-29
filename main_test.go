package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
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

func TestRunConfigManagerKeepsLastGoodInstanceForInvalidUpdate(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "backhaul.toml")
	if err := os.WriteFile(configPath, []byte("version = 1\n"), 0600); err != nil {
		t.Fatal(err)
	}

	var active atomic.Int32
	var starts atomic.Int32
	started := make(chan string, 4)
	run := func(snapshotPath string, ctx context.Context) error {
		contents, err := os.ReadFile(snapshotPath)
		if err != nil {
			return err
		}
		active.Add(1)
		starts.Add(1)
		started <- string(contents)
		<-ctx.Done()
		active.Add(-1)
		return nil
	}
	validate := func(snapshotPath string) error {
		contents, err := os.ReadFile(snapshotPath)
		if err != nil {
			return err
		}
		if string(contents) == "version = 2\n" {
			return errors.New("deliberately invalid candidate")
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runConfigManagerWithValidation(ctx, configPath, 10*time.Millisecond, run, validate)
	}()

	select {
	case contents := <-started:
		if contents != "version = 1\n" {
			t.Fatalf("initial instance received %q", contents)
		}
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("initial configuration instance did not start")
	}

	if err := os.WriteFile(configPath, []byte("version = 2\n"), 0600); err != nil {
		cancel()
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := starts.Load(); got != 1 {
		t.Fatalf("invalid candidate started %d instances, want only the initial instance", got)
	}
	if got := active.Load(); got != 1 {
		t.Fatalf("active instances after invalid update = %d, want 1", got)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("configuration manager returned an error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("configuration manager did not stop")
	}
}

func TestRunConfigManagerRollsBackFailedStartup(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "backhaul.toml")
	if err := os.WriteFile(configPath, []byte("version = 1\n"), 0600); err != nil {
		t.Fatal(err)
	}

	var active atomic.Int32
	started := make(chan string, 8)
	run := func(snapshotPath string, ctx context.Context) error {
		contents, err := os.ReadFile(snapshotPath)
		if err != nil {
			return err
		}
		if string(contents) == "version = 2\n" {
			started <- string(contents)
			return errors.New("simulated listener startup failure")
		}
		active.Add(1)
		started <- string(contents)
		<-ctx.Done()
		active.Add(-1)
		return nil
	}
	validate := func(string) error { return nil }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runConfigManagerWithValidation(ctx, configPath, 10*time.Millisecond, run, validate)
	}()

	waitForConfigStart := func(want string) {
		t.Helper()
		select {
		case got := <-started:
			if got != want {
				t.Fatalf("started configuration = %q, want %q", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("configuration %q did not start", want)
		}
	}
	waitForConfigStart("version = 1\n")
	if err := os.WriteFile(configPath, []byte("version = 2\n"), 0600); err != nil {
		cancel()
		t.Fatal(err)
	}
	waitForConfigStart("version = 2\n")
	waitForConfigStart("version = 1\n")

	if got := active.Load(); got != 1 {
		t.Fatalf("active instances after rollback = %d, want 1", got)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("configuration manager returned an error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("configuration manager did not stop after rollback")
	}
}

func TestWriteConfigSnapshotUsesPrivateTempStorage(t *testing.T) {
	configDir := t.TempDir()
	configPath := filepath.Join(configDir, "backhaul.toml")
	contents := []byte("version = 1\n")
	if err := os.WriteFile(configPath, contents, 0600); err != nil {
		t.Fatal(err)
	}

	snapshotPath, err := writeConfigSnapshot(configPath, contents)
	if err != nil {
		t.Fatalf("write snapshot for read-only config directory: %v", err)
	}
	defer os.Remove(snapshotPath)

	if filepath.Dir(snapshotPath) != os.TempDir() {
		t.Fatalf("snapshot directory = %q, want system temp directory %q", filepath.Dir(snapshotPath), os.TempDir())
	}
	info, err := os.Stat(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if got := info.Mode().Perm(); got != 0600 {
			t.Fatalf("snapshot permissions = %#o, want 0600", got)
		}
	}
	got, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(contents) {
		t.Fatalf("snapshot contents = %q, want %q", got, contents)
	}
}
