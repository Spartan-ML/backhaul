package transport

import (
	"context"

	"github.com/sirupsen/logrus"
)

// watchHTTPServer restarts a transport if its HTTP listener stops while the
// owning transport is still active. Normal context-driven shutdown is ignored.
func watchHTTPServer(ctx context.Context, serveFinished <-chan struct{}, restart func(), logger *logrus.Logger, name string) {
	select {
	case <-ctx.Done():
		return
	case <-serveFinished:
		if ctx.Err() != nil {
			return
		}
		logger.Warnf("%s listener stopped unexpectedly; restarting transport", name)
		restart()
	}
}
