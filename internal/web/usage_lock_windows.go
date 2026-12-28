//go:build windows

package web

import (
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

func withUsageFileLock(path string, operation func() error) error {
	lockFile, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("open usage lock file: %w", err)
	}
	defer lockFile.Close()

	var overlapped windows.Overlapped
	flags := uint32(windows.LOCKFILE_EXCLUSIVE_LOCK)
	if err := windows.LockFileEx(windows.Handle(lockFile.Fd()), flags, 0, 1, 0, &overlapped); err != nil {
		return fmt.Errorf("acquire usage file lock: %w", err)
	}
	defer func() {
		_ = windows.UnlockFileEx(windows.Handle(lockFile.Fd()), 0, 1, 0, &overlapped)
	}()
	return operation()
}
