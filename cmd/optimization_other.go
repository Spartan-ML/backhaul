//go:build !linux

package cmd

// ApplyTCPTuning is a Linux-only, opt-in host optimization. Other platforms
// retain their operating-system defaults.
func ApplyTCPTuning() {
	logger.Info("host TCP tuning is supported only on Linux; skipping")
}
