//go:build windows

package network

import "syscall"

// Winsock does not expose SO_REUSEPORT. Preserve SO_REUSEADDR behavior for
// outbound sockets that bind a configured local source address.
func ReusePortControl(_, _ string, raw syscall.RawConn) error {
	return setSocketOption(raw, "SO_REUSEADDR", syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
}
