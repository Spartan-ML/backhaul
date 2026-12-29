//go:build !windows

package network

import (
	"fmt"
	"syscall"
)

func setTCPMaxSegment(raw syscall.RawConn, value int) error {
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		optionErr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, value)
	}); err != nil {
		return fmt.Errorf("control socket while setting MSS: %w", err)
	}
	if optionErr != nil {
		return fmt.Errorf("failed to set MSS: %w", optionErr)
	}
	return nil
}
