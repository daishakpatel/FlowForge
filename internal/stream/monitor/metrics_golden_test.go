package monitor

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

var update = flag.Bool("update", false, "rewrite testdata/stream_metric_names.golden")

// TestStreamMetricNames_Golden (task 05.09 §8): the names of every stream metric (processor,
// aggregator, monitor gauges) are a contract (00E §11.1, dashboards, alerts); a rename or a
// removal fails here. Regenerate with -update and review the diff.
func TestStreamMetricNames_Golden(t *testing.T) {
	t.Parallel()
	reg := obs.NewRegistry()
	if _, err := processor.NewMetrics(reg); err != nil {
		t.Fatal(err)
	}
	if _, err := aggregator.NewMetrics(reg); err != nil {
		t.Fatal(err)
	}
	if _, err := NewGauges(reg); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(reg.Names(), "\n") + "\n"
	path := filepath.Join("testdata", "stream_metric_names.golden")
	if *update {
		if err := os.MkdirAll("testdata", 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path) //nolint:gosec // G304: a fixed testdata path
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("stream metric names changed:\ngot:\n%s\nwant:\n%s", got, want)
	}
}
