package transport

const maxConcurrentServerHandshakes = 256

type handshakeLimiter struct {
	slots chan struct{}
}

func newHandshakeLimiter(limit int) *handshakeLimiter {
	if limit < 1 {
		limit = 1
	}
	return &handshakeLimiter{slots: make(chan struct{}, limit)}
}

// TryAcquire never blocks the listener. Callers close newly accepted
// connections when the configured handshake budget is exhausted.
func (l *handshakeLimiter) TryAcquire() bool {
	select {
	case l.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l *handshakeLimiter) Release() {
	<-l.slots
}
