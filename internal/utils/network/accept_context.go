package network

import (
	"context"
	"errors"
	"net"
)

// AcceptContext makes a blocking listener accept interruptible by context
// cancellation without leaving an accept goroutine behind.
func AcceptContext(ctx context.Context, listener net.Listener) (net.Conn, error) {
	stop := context.AfterFunc(ctx, func() {
		_ = listener.Close()
	})
	conn, err := listener.Accept()
	stop()
	if ctx.Err() != nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, ctx.Err()
	}
	if errors.Is(err, net.ErrClosed) && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return conn, err
}
