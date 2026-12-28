package transport

import (
	"context"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestWatchHTTPServerRestartsAfterUnexpectedServeExit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveFinished := make(chan struct{})
	restarted := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchHTTPServer(ctx, serveFinished, func() { restarted <- struct{}{} }, logrus.New(), "test")
	}()

	close(serveFinished)
	select {
	case <-restarted:
	case <-time.After(time.Second):
		t.Fatal("transport was not restarted after HTTP Serve exited")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HTTP serve watcher did not exit after restart")
	}
}

func TestWatchHTTPServerIgnoresIntentionalShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	serveFinished := make(chan struct{})
	restarted := make(chan struct{}, 1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		watchHTTPServer(ctx, serveFinished, func() { restarted <- struct{}{} }, logrus.New(), "test")
	}()

	cancel()
	close(serveFinished)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HTTP serve watcher did not stop after context cancellation")
	}
	select {
	case <-restarted:
		t.Fatal("transport restarted during intentional shutdown")
	default:
	}
}
