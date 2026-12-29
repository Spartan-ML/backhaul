package web

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestReadUsageFileRejectsCorruptJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.json")
	if err := os.WriteFile(path, []byte(`[{"Port":443,"Usage":`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readUsageFile(path); err == nil {
		t.Fatal("corrupt usage file was accepted")
	}
}

func TestPersistUsageRetainsPendingCountersWhenExistingFileIsCorrupt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage.json")
	if err := os.WriteFile(path, []byte("{corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	usage := newTestUsage(path)
	usage.AddOrUpdatePort(443, 2048)
	if err := usage.persistUsageData(); err == nil {
		t.Fatal("persistence succeeded despite corrupt existing usage file")
	}
	pending := usage.snapshotPendingUsage()
	if len(pending) != 1 || pending[0] != (PortUsage{Port: 443, Usage: 2048}) {
		t.Fatalf("pending counters lost after corrupt-file failure: %#v", pending)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "{corrupt" {
		t.Fatalf("corrupt source file was unexpectedly replaced: %q", data)
	}
}

func TestPersistUsageRetainsPendingCountersWhenDirectoryIsNotWritable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX directory permission semantics are required")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "usage.json")
	usage := newTestUsage(path)
	usage.AddOrUpdatePort(443, 4096)

	if err := os.Chmod(dir, 0500); err != nil {
		t.Skipf("cannot restrict temporary directory permissions: %v", err)
	}
	defer func() {
		_ = os.Chmod(dir, 0700)
	}()
	if err := os.WriteFile(filepath.Join(dir, "permission-probe"), []byte("probe"), 0600); err == nil {
		t.Skip("filesystem does not enforce directory write permissions for this test process")
	}

	if err := usage.persistUsageData(); err == nil {
		t.Fatal("usage persistence succeeded in a non-writable directory")
	}
	pending := usage.snapshotPendingUsage()
	if len(pending) != 1 || pending[0] != (PortUsage{Port: 443, Usage: 4096}) {
		t.Fatalf("pending counters lost after filesystem write failure: %#v", pending)
	}

	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatalf("restore directory permissions: %v", err)
	}
	if err := usage.persistUsageData(); err != nil {
		t.Fatalf("retry usage persistence after permissions recover: %v", err)
	}
	persisted, err := readUsageFile(path)
	if err != nil {
		t.Fatalf("read recovered usage file: %v", err)
	}
	if len(persisted) != 1 || persisted[0] != (PortUsage{Port: 443, Usage: 4096}) {
		t.Fatalf("recovered usage data = %#v, want the pending counters", persisted)
	}
}

func TestReadUsageFileMissingAndEmpty(t *testing.T) {
	dir := t.TempDir()
	missing, err := readUsageFile(filepath.Join(dir, "missing.json"))
	if err != nil || len(missing) != 0 {
		t.Fatalf("missing usage file = %#v, %v; want empty without error", missing, err)
	}
	emptyPath := filepath.Join(dir, "empty.json")
	if err := os.WriteFile(emptyPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	empty, err := readUsageFile(emptyPath)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty usage file = %#v, %v; want empty without error", empty, err)
	}
}

func TestMergeUsageDataSaturatesOverflow(t *testing.T) {
	got := mergeUsageData(
		[]PortUsage{{Port: 443, Usage: ^uint64(0) - 1}},
		[]PortUsage{{Port: 443, Usage: 10}},
	)
	if len(got) != 1 || got[0].Usage != ^uint64(0) {
		t.Fatalf("overflow merge = %#v, want saturated uint64 maximum", got)
	}
}

func FuzzReadUsageFile(f *testing.F) {
	f.Add("[]")
	f.Add(`[{"Port":443,"Usage":1024}]`)
	f.Add("{")
	f.Add(strings.Repeat("x", 1024))
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 1<<20 {
			t.Skip()
		}
		path := filepath.Join(t.TempDir(), "usage.json")
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		records, err := readUsageFile(path)
		if err != nil {
			return
		}
		encoded, err := json.Marshal(records)
		if err != nil {
			t.Fatalf("marshal successfully decoded usage: %v", err)
		}
		var decoded []PortUsage
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatalf("round-trip decoded usage: %v", err)
		}
	})
}

func BenchmarkMergeUsageData(b *testing.B) {
	existing := make([]PortUsage, 1024)
	pending := make([]PortUsage, 256)
	for i := range existing {
		existing[i] = PortUsage{Port: 1000 + i, Usage: uint64(i)}
	}
	for i := range pending {
		pending[i] = PortUsage{Port: 1000 + i*2, Usage: uint64(i + 1)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = mergeUsageData(existing, pending)
	}
}
