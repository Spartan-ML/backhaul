package utils

import (
	"context"
	"errors"
	"net/http"
	"time"

	_ "net/http/pprof"

	"github.com/sirupsen/logrus"
)

// ServeHTTP runs an internal HTTP service until its owner context is cancelled.
// Shutdown is bounded so pprof/diagnostic servers cannot hold application
// reload or shutdown indefinitely.
func ServeHTTP(ctx context.Context, addr string, handler http.Handler, logger *logrus.Logger) {
	if handler == nil {
		handler = http.DefaultServeMux
	}
	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- server.ListenAndServe()
	}()

	select {
	case err := <-serveDone:
		if err != nil && !errors.Is(err, http.ErrServerClosed) && ctx.Err() == nil {
			logger.Warnf("internal HTTP server on %s stopped: %v", addr, err)
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := server.Shutdown(shutdownCtx)
		cancel()
		if err != nil {
			logger.Warnf("internal HTTP server on %s did not shut down cleanly: %v", addr, err)
			_ = server.Close()
		}
		select {
		case serveErr := <-serveDone:
			if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) && ctx.Err() == nil {
				logger.Warnf("internal HTTP server on %s stopped: %v", addr, serveErr)
			}
		case <-time.After(time.Second):
			_ = server.Close()
			<-serveDone
		}
	}
}
