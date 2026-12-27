package cmd

import (
	"os/exec"
	"runtime"
	"syscall"
)

// ApplyTCPTuning is deliberately opt-in via apply_host_tuning. It applies a
// conservative set of Linux-wide socket defaults and never raises the hard
// file-descriptor limit. Failures are warnings; they do not prevent startup.
func ApplyTCPTuning() {
	if runtime.GOOS != "linux" {
		logger.Info("host TCP tuning is supported only on Linux; skipping")
		return
	}

	commands := [][]string{
		{"sysctl", "-w", "net.core.rmem_max=16777216"},
		{"sysctl", "-w", "net.core.wmem_max=16777216"},
		{"sysctl", "-w", "net.core.somaxconn=4096"},
		{"sysctl", "-w", "net.ipv4.tcp_max_syn_backlog=8192"},
	}
	for _, args := range commands {
		output, err := exec.Command(args[0], args[1:]...).CombinedOutput()
		if err != nil {
			logger.Warnf("optional host tuning %q was not applied: %v (%s)", args[2], err, output)
			continue
		}
		logger.Infof("optional host tuning applied: %s", args[2])
	}

	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		logger.Warnf("unable to read process file-descriptor limit: %v", err)
		return
	}
	if limit.Cur >= limit.Max {
		logger.Infof("process file-descriptor soft limit already at hard limit: %d", limit.Cur)
		return
	}
	limit.Cur = limit.Max
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		logger.Warnf("unable to raise process file-descriptor soft limit to %d: %v", limit.Max, err)
		return
	}
	logger.Infof("process file-descriptor soft limit raised to existing hard limit: %d", limit.Cur)
}

