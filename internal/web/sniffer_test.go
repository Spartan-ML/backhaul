package web

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func newTestUsage(path string) *Usage {
	logger := logrus.New()
	logger.SetOutput(os.Stderr)
	return NewDataStore("127.0.0.1:0", context.Background(), path, true, "Connected (TCP)", logger)
}

func TestPersistUsageMergesExistingAndPendingCounters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.json")
	initial := []PortUsage{{Port: 80, Usage: 100}, {Port: 443, Usage: 5}}
	data, err := json.Marshal(initial)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	usage := newTestUsage(path)
	usage.AddOrUpdatePort(80, 20)
	usage.AddOrUpdatePort(53, 7)

	if err := usage.persistUsageData(); err != nil {
		t.Fatalf("persist usage: %v", err)
	}

	got, err := readUsageFile(path)
	if err != nil {
		t.Fatalf("read persisted usage: %v", err)
	}
	want := []PortUsage{{Port: 53, Usage: 7}, {Port: 80, Usage: 120}, {Port: 443, Usage: 5}}
	if len(got) != len(want) {
		t.Fatalf("persisted %d ports, want %d: %#v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("persisted[%d] = %#v, want %#v", i, got[i], want[i])
		}
	}
	if pending := usage.snapshotPendingUsage(); len(pending) != 0 {
		t.Fatalf("pending counters were not cleared after persistence: %#v", pending)
	}
	if got := usage.currentTotalTraffic(); got != 132 {
		t.Fatalf("total traffic = %d, want 132", got)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if got := info.Mode().Perm(); got != 0600 {
			t.Fatalf("usage file permissions = %04o, want 0600", got)
		}
	}
}

func TestPersistUsageRetainsCountersWhenWriteFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "usage.json")
	usage := newTestUsage(path)
	usage.AddOrUpdatePort(8443, 4096)

	if err := usage.persistUsageData(); err == nil {
		t.Fatal("expected persistence to fail for a missing parent directory")
	}
	pending := usage.snapshotPendingUsage()
	if len(pending) != 1 || pending[0] != (PortUsage{Port: 8443, Usage: 4096}) {
		t.Fatalf("pending counters lost after failed persistence: %#v", pending)
	}
	if got := usage.currentTotalTraffic(); got != 4096 {
		t.Fatalf("total traffic after failed persistence = %d, want 4096", got)
	}
}

func TestConcurrentUsageUpdatesAndPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.json")
	usage := newTestUsage(path)

	const workers = 8
	const updatesPerWorker = 500
	var workersWG sync.WaitGroup
	workersWG.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer workersWG.Done()
			for j := 0; j < updatesPerWorker; j++ {
				usage.AddOrUpdatePort(443, 1)
			}
		}()
	}
	workersWG.Wait()

	if err := usage.persistUsageData(); err != nil {
		t.Fatalf("persist concurrently updated usage: %v", err)
	}
	got, err := readUsageFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != (PortUsage{Port: 443, Usage: workers * updatesPerWorker}) {
		t.Fatalf("persisted counters = %#v, want port 443 usage %d", got, workers*updatesPerWorker)
	}
	if got := usage.currentTotalTraffic(); got != workers*updatesPerWorker {
		t.Fatalf("total traffic = %d, want %d", got, workers*updatesPerWorker)
	}
}

func TestTunnelStatusIsSafeForConcurrentAccess(t *testing.T) {
	usage := newTestUsage(filepath.Join(t.TempDir(), "usage.json"))
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				usage.SetTunnelStatus("Connected")
				_ = usage.currentTunnelStatus()
				if i%2 == 0 {
					usage.SetTunnelStatus("Disconnected")
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestHealthHandlerAndMethodRestrictions(t *testing.T) {
	usage := newTestUsage(filepath.Join(t.TempDir(), "usage.json"))

	response := httptest.NewRecorder()
	usage.healthHandler(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if response.Code != http.StatusOK || response.Body.String() != "{\"status\":\"ok\"}\n" {
		t.Fatalf("health response = %d %q", response.Code, response.Body.String())
	}

	response = httptest.NewRecorder()
	usage.healthHandler(response, httptest.NewRequest(http.MethodPost, "/healthz", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /healthz status = %d, want %d", response.Code, http.StatusMethodNotAllowed)
	}
}

func TestMonitorPersistsWithoutHTTPMonitoring(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.json")
	ctx, cancel := context.WithCancel(context.Background())
	usage := NewDataStore("127.0.0.1:0", ctx, path, true, "Connected", logrus.New())
	done := make(chan struct{})
	go func() {
		defer close(done)
		usage.Monitor()
	}()

	usage.AddOrUpdatePort(80, 1234)
	cancel()
	<-done

	got, err := readUsageFile(path)
	if err != nil {
		t.Fatalf("read final usage file: %v", err)
	}
	if len(got) != 1 || got[0] != (PortUsage{Port: 80, Usage: 1234}) {
		t.Fatalf("final usage = %#v, want port 80 usage 1234", got)
	}
}

func TestUsagePersistenceContinuesWhenMonitoringPortIsUnavailable(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	path := filepath.Join(t.TempDir(), "usage.json")
	ctx, cancel := context.WithCancel(context.Background())
	usage := NewDataStore(occupied.Addr().String(), ctx, path, true, "Connected", logrus.New())
	done := make(chan struct{})
	go func() {
		defer close(done)
		usage.Monitor()
	}()

	// Allow ListenAndServe to fail because the address is already occupied.
	time.Sleep(100 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("usage persistence stopped when the monitoring HTTP bind failed")
	default:
	}

	usage.AddOrUpdatePort(443, 9876)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("usage persistence did not stop after owner context cancellation")
	}

	got, err := readUsageFile(path)
	if err != nil {
		t.Fatalf("read final usage file: %v", err)
	}
	if len(got) != 1 || got[0] != (PortUsage{Port: 443, Usage: 9876}) {
		t.Fatalf("persisted usage = %#v, want port 443 usage 9876", got)
	}
}

func TestIndependentUsageStoresSerializePersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared-usage.json")
	first := newTestUsage(path)
	second := newTestUsage(path)
	first.AddOrUpdatePort(443, 1200)
	second.AddOrUpdatePort(443, 3400)

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs <- first.persistUsageData()
	}()
	go func() {
		defer wg.Done()
		errs <- second.persistUsageData()
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("persist shared usage file: %v", err)
		}
	}

	got, err := readUsageFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != (PortUsage{Port: 443, Usage: 4600}) {
		t.Fatalf("shared usage totals = %#v, want port 443 usage 4600", got)
	}
}

func TestRecoveryDiagnosticsHandlerAndMethodRestrictions(t *testing.T) {
	usage := newTestUsage(filepath.Join(t.TempDir(), "usage.json"))
	usage.SetRecoveryDiagnosticsProvider(func() any {
		return map[string]any{"transport": "TCP", "endpointCount": 2}
	})

	response := httptest.NewRecorder()
	usage.recoveryHandler(response, httptest.NewRequest(http.MethodGet, "/recovery", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("GET /recovery status = %d, want 200", response.Code)
	}
	if response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", response.Header().Get("Cache-Control"))
	}
	var body map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode recovery response: %v", err)
	}
	if body["transport"] != "TCP" || body["endpointCount"] != float64(2) {
		t.Fatalf("recovery response = %#v", body)
	}

	response = httptest.NewRecorder()
	usage.recoveryHandler(response, httptest.NewRequest(http.MethodPost, "/recovery", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /recovery status = %d, want 405", response.Code)
	}
}

func TestRecoveryDiagnosticsHandlerUnavailableWithoutProvider(t *testing.T) {
	usage := newTestUsage(filepath.Join(t.TempDir(), "usage.json"))
	response := httptest.NewRecorder()
	usage.recoveryHandler(response, httptest.NewRequest(http.MethodGet, "/recovery", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /recovery without provider = %d, want 503", response.Code)
	}
	if response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q for unavailable diagnostics, want no-store", response.Header().Get("Cache-Control"))
	}
}
