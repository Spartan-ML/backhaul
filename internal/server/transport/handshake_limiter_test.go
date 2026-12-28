package transport

import "testing"

func TestHandshakeLimiterBoundsConcurrentWork(t *testing.T) {
	limiter := newHandshakeLimiter(2)
	if !limiter.TryAcquire() || !limiter.TryAcquire() {
		t.Fatal("limiter rejected work below its capacity")
	}
	if limiter.TryAcquire() {
		t.Fatal("limiter admitted work beyond its capacity")
	}
	limiter.Release()
	if !limiter.TryAcquire() {
		t.Fatal("limiter did not release a slot")
	}
}

func TestHandshakeLimiterNormalizesInvalidCapacity(t *testing.T) {
	limiter := newHandshakeLimiter(0)
	if !limiter.TryAcquire() {
		t.Fatal("limiter with normalized capacity should admit one worker")
	}
	if limiter.TryAcquire() {
		t.Fatal("limiter with normalized capacity admitted too many workers")
	}
}
