//go:build windows

package network

import (
	"syscall"
)

// ReusePortControl is a no-op on Windows. SO_REUSEPORT is not supported by
// Winsock; Windows listener exclusivity is controlled by the Go net package.
func ReusePortControl(_, _ string, _ syscall.RawConn) error {
	return nil
}
