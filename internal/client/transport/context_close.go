package transport

import (
	"context"
	"io"
)

// closeWhenContextDone keeps a control connection interruptible after the
// function that established it has returned.
func closeWhenContextDone(ctx context.Context, closer io.Closer) {
	context.AfterFunc(ctx, func() { _ = closer.Close() })
}
