package transport

// maxDynamicPoolConnections is a hard safety ceiling for adaptive connection
// pools. Configuration validation also ensures the initial pool fits this cap.
const maxDynamicPoolConnections = 128

func poolCanGrow(current int) bool {
	return current < maxDynamicPoolConnections
}
