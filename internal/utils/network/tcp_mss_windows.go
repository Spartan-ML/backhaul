//go:build windows

package network

import "syscall"

// Windows does not expose TCP_MAXSEG through Winsock. MSS tuning is therefore
// intentionally ignored on this platform; the operating system negotiates MSS.
func setTCPMaxSegment(_ syscall.RawConn, _ int) error {
	return nil
}
