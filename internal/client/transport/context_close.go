package transport

import (
	"context"
	"io"
)

// closeWhenContextDone keeps a control connection interruptible after the
// function that established it has returned. Call the returned stop function
// when the handler exits to release the context callback.
func closeWhenContextDone(ctx context.Context, closer io.Closer) func() bool {
	if ctx == nil || closer == nil {
		return func() bool { return false }
	}
	return context.AfterFunc(ctx, func() { _ = closer.Close() })
}
