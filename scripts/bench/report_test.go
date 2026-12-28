package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The report leads with misses, judges each target on its worst valid rep, says when a target
// has no valid measurement, and rewrites only the generated section.
func TestRender_SampleResults(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	report := filepath.Join(dir, "report.md")
	before := "# Report\n\nhand-written intro\n\n" + begin + "\nold\n" + end + "\n\n## Analysis\n\nhand-written analysis\n"
	if err := os.WriteFile(report, []byte(before), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run("testdata/sample", report); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(report) //nolint:gosec // G304: the test's own temp file
	if err != nil {
		t.Fatal(err)
	}
	got := string(b)
	for _, want := range []string{
		"hand-written intro", "## Analysis\n\nhand-written analysis", "Sample CPU",
		"| **MISS** | Sustained task throughput", "190.5 tasks/s", // worst valid rep of L1b; rep 3 is not valid
		"| PASS | Raft leader failover", "2.40 s", // worst of 1.8 s and 2.4 s against ≤ 3 s
		"| NOT MEASURED | AI investigation",
		"| **MISS** | Raft write latency p99 (3 nodes, fsync on) at 200 writes/s | < 50 ms | 9000.0 ms | 9000.0 ms – 9000.0 ms | 1 of 1 |", // only the 200/s variant counts
		"generator: behind",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("report lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "\nold\n") {
		t.Error("the old generated section survived")
	}
	miss, pass, none := strings.Index(got, "**MISS**"), strings.Index(got, "| PASS |"), strings.Index(got, "NOT MEASURED |")
	if miss >= none || none >= pass {
		t.Errorf("order: MISS at %d, NOT MEASURED at %d, PASS at %d; misses must lead", miss, none, pass)
	}
}

func TestRender_RefusesAReportWithoutMarkers(t *testing.T) {
	t.Parallel()
	report := filepath.Join(t.TempDir(), "report.md")
	if err := os.WriteFile(report, []byte("# no markers\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run("testdata/sample", report); err == nil {
		t.Error("rendered into a report without the generated-section markers")
	}
}
