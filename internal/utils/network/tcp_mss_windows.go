//go:build windows

package network

import "syscall"

// Winsock does not expose TCP_MAXSEG. The operating system negotiates MSS.
func setTCPMaxSegment(_ syscall.RawConn, _ int) error {
	return nil
}
