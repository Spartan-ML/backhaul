package web

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	stdnet "net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/net"

	"github.com/sirupsen/logrus"
)

type Usage struct {
	dataStore           sync.Map
	listenAddr          string
	shutdownCtx         context.Context
	cancelFunc          context.CancelFunc
	server              *http.Server
	logger              *logrus.Logger
	sniffer             bool
	snifferLog          string
	mu                  sync.RWMutex
	saveMu              sync.Mutex
	statusMu            sync.RWMutex
	totalTraffic        uint64
	tunnelStatus        string
	diagnosticsMu       sync.RWMutex
	diagnosticsProvider func() any
}

type PortUsage struct {
	Port  int
	Usage uint64
}

type SystemStats struct {
	TunnelStatus    string `json:"tunnelStatus"`
	CPUUsage        string `json:"cpuUsage"`
	RAMUsage        string `json:"ramUsage"`
	DiskUsage       string `json:"diskUsage"`
	SwapUsage       string `json:"swapUsage"`
	NetworkTraffic  string `json:"networkTraffic"`
	UploadSpeed     string `json:"uploadSpeed"`
	DownloadSpeed   string `json:"downloadSpeed"`
	BackhaulTraffic string `json:"backhaulTraffic"`
	Sniffer         string `json:"sniffer"`
	AllConnections  string `json:"allConnections"`
}

func NewDataStore(listenAddr string, shutdownCtx context.Context, snifferLog string, sniffer bool, tunnelStatus string, logger *logrus.Logger) *Usage {
	ctx, cancel := context.WithCancel(shutdownCtx)
	u := &Usage{
		listenAddr:   listenAddr,
		shutdownCtx:  ctx,
		cancelFunc:   cancel,
		logger:       logger,
		sniffer:      sniffer,
		snifferLog:   snifferLog,
		tunnelStatus: tunnelStatus,
	}
	if existing, err := readUsageFile(snifferLog); err != nil {
		logger.Warnf("unable to load existing usage totals from %s: %v", snifferLog, err)
	} else {
		for _, usage := range existing {
			u.totalTraffic = saturatingAdd(u.totalTraffic, usage.Usage)
		}
	}
	return u
}

func (m *Usage) Monitor() {
	defer m.cancelFunc()

	_, port, addrErr := stdnet.SplitHostPort(m.listenAddr)
	monitoringEnabled := addrErr != nil || port != "0"

	mux := http.NewServeMux()
	mux.HandleFunc("/", m.handleIndex)
	mux.HandleFunc("/stats", m.statsHandler)
	mux.HandleFunc("/healthz", m.healthHandler)
	mux.HandleFunc("/recovery", m.recoveryHandler)
	if m.sniffer {
		mux.HandleFunc("/data", m.handleData)
	}
	if monitoringEnabled {
		m.server = &http.Server{
			Addr:              m.listenAddr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       30 * time.Second,
		}
	}

	var saveWG sync.WaitGroup
	if m.sniffer {
		saveWG.Add(1)
		go func() {
			defer saveWG.Done()
			ticker := time.NewTicker(15 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-m.shutdownCtx.Done():
					return
				case <-ticker.C:
					m.saveUsageData()
				}
			}
		}()
	}

	if !monitoringEnabled {
		if !m.sniffer {
			return
		}
		m.logger.Info("usage persistence enabled without the monitoring HTTP interface")
		<-m.shutdownCtx.Done()
		saveWG.Wait()
		m.saveUsageData()
		return
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- m.server.ListenAndServe()
	}()

	m.logger.Info("monitoring service listening on ", m.listenAddr)
	select {
	case err := <-serveDone:
		if err != nil && err != http.ErrServerClosed && m.shutdownCtx.Err() == nil {
			m.logger.Errorf("monitoring server error: %v", err)
		}
		// Traffic accounting is independent of the optional HTTP dashboard.
		// Keep the persistence worker alive after a bind/runtime failure until
		// the owning transport is stopped.
		if m.sniffer && m.shutdownCtx.Err() == nil {
			<-m.shutdownCtx.Done()
		}
	case <-m.shutdownCtx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := m.server.Shutdown(shutdownCtx); err != nil {
			m.logger.Warnf("monitoring server shutdown failed: %v; forcing close", err)
			_ = m.server.Close()
		}
		cancel()
		select {
		case err := <-serveDone:
			if err != nil && err != http.ErrServerClosed && m.shutdownCtx.Err() == nil {
				m.logger.Errorf("monitoring server stopped: %v", err)
			}
		case <-time.After(time.Second):
			_ = m.server.Close()
			<-serveDone
		}
	}
	// Stop the persistence worker once the owning transport has shut down.
	m.cancelFunc()
	saveWG.Wait()
	if m.sniffer {
		m.saveUsageData()
	}
}

//go:embed index.html
var indexHTML embed.FS

func (m *Usage) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	usageData := m.getUsageFromFile()
	readableData := m.usageDataWithReadableUsage(usageData)

	tmpl, err := template.ParseFS(indexHTML, "index.html")
	if err != nil {
		m.logger.Errorf("error parsing template: %v", err)
		return
	}

	err = tmpl.Execute(w, readableData)
	if err != nil {
		m.logger.Errorf("error executing template: %v", err)
	}
}

func (m *Usage) handleData(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	usageData := m.getUsageFromFile()
	readableData := m.usageDataWithReadableUsage(usageData)

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(readableData); err != nil {
		m.logger.Errorf("error encoding JSON response: %v", err)
	}
}

func (m *Usage) statsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	stats, err := m.getSystemStats(m.shutdownCtx)
	if err != nil {
		m.logger.Errorf("error fetching system stats: %v", err)
		http.Error(w, "unable to fetch system statistics", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := json.NewEncoder(w).Encode(stats); err != nil {
		m.logger.Error("Error encoding JSON:", err)
	}
}

// SetRecoveryDiagnosticsProvider installs a read-only, on-demand diagnostics
// snapshot. The provider must return sanitized data and must not block.
func (m *Usage) SetRecoveryDiagnosticsProvider(provider func() any) {
	m.diagnosticsMu.Lock()
	m.diagnosticsProvider = provider
	m.diagnosticsMu.Unlock()
}

func (m *Usage) recoveryHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	m.diagnosticsMu.RLock()
	provider := m.diagnosticsProvider
	m.diagnosticsMu.RUnlock()
	if provider == nil {
		http.Error(w, "recovery diagnostics unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := json.NewEncoder(w).Encode(provider()); err != nil {
		m.logger.Errorf("error encoding recovery diagnostics: %v", err)
	}
}

func (m *Usage) AddOrUpdatePort(port int, usage uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	value, ok := m.dataStore.Load(port)
	if ok {
		portUsage, valid := value.(PortUsage)
		if !valid {
			portUsage = PortUsage{Port: port}
		}
		portUsage.Usage = saturatingAdd(portUsage.Usage, usage)
		m.dataStore.Store(port, portUsage)
	} else {
		m.dataStore.Store(port, PortUsage{Port: port, Usage: usage})
	}
	m.totalTraffic = saturatingAdd(m.totalTraffic, usage)
}

func (m *Usage) saveUsageData() {
	if err := m.persistUsageData(); err != nil {
		m.logger.Errorf("error persisting usage data: %v", err)
	}
}

// persistUsageData merges pending counters with the on-disk totals and commits
// the result atomically. Pending counters are only consumed after the new file
// has been safely written, so a failed write cannot silently discard traffic.
func (m *Usage) persistUsageData() error {
	m.saveMu.Lock()
	defer m.saveMu.Unlock()

	// Serialize the complete read/merge/rename transaction across processes
	// that share the same persistence path.
	return withUsageFileLock(m.snifferLog, func() error {
		existing, err := readUsageFile(m.snifferLog)
		if err != nil {
			return fmt.Errorf("read existing usage data: %w", err)
		}

		pending := m.snapshotPendingUsage()
		merged := mergeUsageData(existing, pending)
		data, err := json.MarshalIndent(merged, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal usage data: %w", err)
		}
		if err := writeUsageFileAtomically(m.snifferLog, data); err != nil {
			return fmt.Errorf("write usage data: %w", err)
		}

		// AddOrUpdatePort may have received more bytes while the file was being
		// written. Subtract only the snapshot that was committed, leaving newer
		// increments pending for the next flush.
		m.mu.Lock()
		for _, saved := range pending {
			value, ok := m.dataStore.Load(saved.Port)
			if !ok {
				continue
			}
			current, ok := value.(PortUsage)
			if !ok {
				continue
			}
			if current.Usage <= saved.Usage {
				m.dataStore.Delete(saved.Port)
				continue
			}
			current.Usage -= saved.Usage
			m.dataStore.Store(saved.Port, current)
		}
		m.mu.Unlock()
		return nil
	})
}

func (m *Usage) snapshotPendingUsage() []PortUsage {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var pending []PortUsage
	m.dataStore.Range(func(_, value interface{}) bool {
		if usage, ok := value.(PortUsage); ok {
			pending = append(pending, usage)
		}
		return true
	})
	sort.Slice(pending, func(i, j int) bool {
		return pending[i].Port < pending[j].Port
	})
	return pending
}

func readUsageFile(path string) ([]PortUsage, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}

	var usageData []PortUsage
	if err := json.Unmarshal(data, &usageData); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	sort.Slice(usageData, func(i, j int) bool {
		return usageData[i].Port < usageData[j].Port
	})
	return usageData, nil
}

func mergeUsageData(existing, pending []PortUsage) []PortUsage {
	usageByPort := make(map[int]uint64, len(existing)+len(pending))
	for _, usage := range existing {
		usageByPort[usage.Port] = saturatingAdd(usageByPort[usage.Port], usage.Usage)
	}
	for _, usage := range pending {
		usageByPort[usage.Port] = saturatingAdd(usageByPort[usage.Port], usage.Usage)
	}

	merged := make([]PortUsage, 0, len(usageByPort))
	for port, usage := range usageByPort {
		merged = append(merged, PortUsage{Port: port, Usage: usage})
	}
	sort.Slice(merged, func(i, j int) bool {
		return merged[i].Port < merged[j].Port
	})
	return merged
}

func writeUsageFileAtomically(path string, data []byte) error {
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	temp, err := os.CreateTemp(dir, "."+base+".tmp-*")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)

	if err := temp.Chmod(0600); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return err
	}

	// Best-effort directory sync makes the rename durable across a crash on
	// filesystems that support syncing directory metadata.
	if directory, err := os.Open(dir); err == nil {
		_ = directory.Sync()
		_ = directory.Close()
	}
	return nil
}

func (m *Usage) getUsageFromFile() []PortUsage {
	// Keep the disk snapshot and in-memory pending counters consistent with
	// persistUsageData's atomic write-and-subtract transaction. Without this
	// lock, a reader can observe the newly written file before the same
	// counters are removed from memory and report them twice.
	m.saveMu.Lock()
	defer m.saveMu.Unlock()

	usageData, err := readUsageFile(m.snifferLog)
	if err != nil {
		m.logger.Errorf("error reading usage data: %v", err)
		return m.snapshotPendingUsage()
	}
	return mergeUsageData(usageData, m.snapshotPendingUsage())
}

func saturatingAdd(a, b uint64) uint64 {
	if ^uint64(0)-a < b {
		return ^uint64(0)
	}
	return a + b
}

func (m *Usage) SetTunnelStatus(status string) {
	m.statusMu.Lock()
	m.tunnelStatus = status
	m.statusMu.Unlock()
}

func (m *Usage) currentTunnelStatus() string {
	m.statusMu.RLock()
	defer m.statusMu.RUnlock()
	return m.tunnelStatus
}

func (m *Usage) currentTotalTraffic() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.totalTraffic
}

func (m *Usage) healthHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{\"status\":\"ok\"}\n"))
}

func (m *Usage) usageDataWithReadableUsage(usageData []PortUsage) []struct {
	Port          int
	ReadableUsage string
} {
	var result []struct {
		Port          int
		ReadableUsage string
	}

	for _, portUsage := range usageData {
		result = append(result, struct {
			Port          int
			ReadableUsage string
		}{
			Port:          portUsage.Port,
			ReadableUsage: m.convertBytesToReadable(portUsage.Usage),
		})
	}

	return result
}

// collectUsageDataFromSyncMap gathers data from sync.Map
func (m *Usage) collectUsageDataFromSyncMap() []PortUsage {
	m.mu.Lock()
	defer m.mu.Unlock()

	var usageData []PortUsage
	m.dataStore.Range(func(key, value interface{}) bool {
		if portUsage, ok := value.(PortUsage); ok {
			usageData = append(usageData, portUsage)
			m.dataStore.Delete(key)
		}
		return true
	})
	return usageData
}

// ConvertBytesToReadable converts bytes into a human-readable format (KB, MB, GB)
func (m *Usage) convertBytesToReadable(bytes uint64) string {
	const (
		KB = 1 << (10 * 1) // 1024 bytes
		MB = 1 << (10 * 2) // 1024 KB
		GB = 1 << (10 * 3) // 1024 MB
		TB = 1 << (10 * 4) // 1024 TB
	)

	switch {
	case bytes >= TB:
		return fmt.Sprintf("%.2f TB", float64(bytes)/float64(TB))
	case bytes >= GB:
		return fmt.Sprintf("%.2f GB", float64(bytes)/float64(GB))
	case bytes >= MB:
		return fmt.Sprintf("%.2f MB", float64(bytes)/float64(MB))
	case bytes >= KB:
		return fmt.Sprintf("%.2f KB", float64(bytes)/float64(KB))
	default:
		return fmt.Sprintf("%d B", bytes) // Bytes
	}
}

func (m *Usage) getSystemStats(ctx context.Context) (*SystemStats, error) {

	// Get initial network stats
	initialStats, err := m.getNetworkStats()
	if err != nil {
		return nil, err
	}

	// Wait for a one-second measurement interval, but remain cancellable.
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}

	// Get updated network stats
	finalStats, err := m.getNetworkStats()
	if err != nil {
		return nil, err
	}

	// Get CPU usage
	cpuPercent, err := cpu.Percent(0, false)
	if err != nil {
		return nil, err
	}

	// Get RAM usage
	memStats, err := mem.VirtualMemory()
	if err != nil {
		return nil, err
	}

	// Get Disk usage
	diskStats, err := disk.Usage("/")
	if err != nil {
		return nil, err
	}

	// Get Swap usage
	swapStats, err := mem.SwapMemory()
	if err != nil {
		return nil, err
	}

	// Get Network traffic
	netStats, err := net.IOCounters(false)
	if err != nil {
		return nil, err
	}
	if len(netStats) == 0 {
		return nil, fmt.Errorf("no network IO counters found")
	}

	// Get all active network connections (TCP, UDP, etc.)
	connections, err := net.Connections("all")
	if err != nil {
		return nil, err
	}

	// Calculate upload and download speeds
	var uploadBytes, downloadBytes uint64
	if finalStats.BytesSent >= initialStats.BytesSent {
		uploadBytes = finalStats.BytesSent - initialStats.BytesSent
	}
	if finalStats.BytesRecv >= initialStats.BytesRecv {
		downloadBytes = finalStats.BytesRecv - initialStats.BytesRecv
	}
	uploadSpeed := float64(uploadBytes)
	downloadSpeed := float64(downloadBytes)

	if len(cpuPercent) == 0 {
		return nil, fmt.Errorf("no CPU usage data available")
	}
	stats := &SystemStats{
		TunnelStatus:    m.currentTunnelStatus(),
		CPUUsage:        m.formatFloat(cpuPercent[0]),
		RAMUsage:        m.convertBytesToReadable(memStats.Used),
		DiskUsage:       m.convertBytesToReadable(diskStats.Used),
		SwapUsage:       m.convertBytesToReadable(swapStats.Used),
		NetworkTraffic:  m.convertBytesToReadable(netStats[0].BytesSent + netStats[0].BytesRecv),
		DownloadSpeed:   m.formatSpeed(downloadSpeed),
		UploadSpeed:     m.formatSpeed(uploadSpeed),
		BackhaulTraffic: m.convertBytesToReadable(m.currentTotalTraffic()),
		Sniffer:         map[bool]string{true: "Running", false: "Not running"}[m.sniffer],
		AllConnections:  fmt.Sprintf("%d", len(connections)),
	}

	return stats, nil
}

func (m *Usage) formatSpeed(bytesPerSec float64) string {
	if bytesPerSec >= 1e9 {
		return fmt.Sprintf("%.2f GB/s", bytesPerSec/1e9)
	} else if bytesPerSec >= 1e6 {
		return fmt.Sprintf("%.2f MB/s", bytesPerSec/1e6)
	} else if bytesPerSec >= 1e3 {
		return fmt.Sprintf("%.2f KB/s", bytesPerSec/1e3)
	}
	return fmt.Sprintf("%.2f B/s", bytesPerSec)
}

func (m *Usage) formatFloat(value float64) string {
	return fmt.Sprintf("%.2f%%", value)
}

func (m *Usage) getNetworkStats() (*net.IOCountersStat, error) {
	ioCounters, err := net.IOCounters(false)
	if err != nil {
		return nil, err
	}
	if len(ioCounters) == 0 {
		return nil, fmt.Errorf("no network IO counters found")
	}
	return &ioCounters[0], nil
}
