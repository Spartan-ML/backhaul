//go:build !windows

package network

import (
	"fmt"
	"syscall"
)

// setSocketOption preserves errors returned by SetsockoptInt inside the
// RawConn.Control callback. The callback has no return value, so its syscall
// error must be captured separately from RawConn.Control's own error.
func setSocketOption(raw syscall.RawConn, name string, level, option, value int) error {
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		optionErr = syscall.SetsockoptInt(int(fd), level, option, value)
	}); err != nil {
		return fmt.Errorf("control socket while setting %s: %w", name, err)
	}
	if optionErr != nil {
		return fmt.Errorf("failed to set %s: %w", name, optionErr)
	}
	return nil
}
