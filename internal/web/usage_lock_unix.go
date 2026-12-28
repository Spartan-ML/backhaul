//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package web

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func withUsageFileLock(path string, operation func() error) error {
	lockFile, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("open usage lock file: %w", err)
	}
	defer lockFile.Close()

	if err := unix.Flock(int(lockFile.Fd()), unix.LOCK_EX); err != nil {
		return fmt.Errorf("acquire usage file lock: %w", err)
	}
	defer func() { _ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN) }()
	return operation()
}
