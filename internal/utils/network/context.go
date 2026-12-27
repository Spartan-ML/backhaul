package network

import (
	"context"
	"time"
)

// SleepContext waits for the requested duration or returns immediately when
// the operation context is cancelled. It is intended for retry and backoff loops.
func SleepContext(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
