//go:build windows

package network

import "syscall"

// Winsock does not expose the SO_REUSEPORT behavior used by the Unix
// implementation. Leave listener exclusivity to the Go runtime.
func ReusePortControl(_, _ string, _ syscall.RawConn) error {
	return nil
}
