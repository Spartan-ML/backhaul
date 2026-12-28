//go:build !windows && !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package web

// Unsupported platforms retain the atomic file replacement behavior. Native
// inter-process advisory locks are provided for Windows, macOS, BSD, and Linux.
func withUsageFileLock(_ string, operation func() error) error {
	return operation()
}
