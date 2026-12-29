//go:build windows

package network

import (
	"fmt"
	"syscall"
)

func setSocketOption(raw syscall.RawConn, name string, level, option, value int) error {
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		optionErr = syscall.SetsockoptInt(syscall.Handle(fd), level, option, value)
	}); err != nil {
		return fmt.Errorf("control socket while setting %s: %w", name, err)
	}
	if optionErr != nil {
		return fmt.Errorf("failed to set %s: %w", name, optionErr)
	}
	return nil
}
