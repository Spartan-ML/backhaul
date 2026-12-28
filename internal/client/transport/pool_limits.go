package transport

import "context"

// maxDynamicPoolConnections is a hard safety ceiling for adaptive connection
// pools. Configuration validation also ensures the initial pool fits this cap.
const maxDynamicPoolConnections = 128

func poolCanGrow(current int) bool {
	return current < maxDynamicPoolConnections
}


// signalPoolDecrease queues a request to suppress one replacement connection.
// It never blocks pool maintenance when the queue is full or the transport is
// shutting down.
func signalPoolDecrease(ctx context.Context, controlFlow chan<- struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	default:
	}
	select {
	case controlFlow <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	default:
		return false
	}
}
