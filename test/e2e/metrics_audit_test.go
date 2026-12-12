//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/daishakpatel/flowforge/internal/obs/catalogue"
)

// TestMetricsCatalogue (08.02 §8, make test-metrics): the whole platform (Raft coordination, the
// market-data pipeline, the real AI service in mock mode) runs a market-data workflow and a
// failing one that the AI investigates; then every process is scraped and checked against
// metrics/catalogue.yaml: no undeclared flowforge_* metric, no wrong type or labels, no forbidden
// or over-cap label, and every catalogue metric of a scraped service is present (save those
// marked seen_when). FF_E2E_METRICS_DUMP=<file> also writes what each service exported.
func TestMetricsCatalogue(t *testing.T) {
	python := aiServicePython(t)
	cat, err := catalogue.Load(repoFile("metrics/catalogue.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	h := NewRaft(t)
	k := startKafka(t)
	h.startMarketData(k)
	h.StartAPI()
	h.startAIService(python)
	h.StartScheduler()
	h.StartWorker("worker-1", 4)

	md := h.StartRun(h.createFromYAML("market-data-hourly.yaml"), nil)
	failing := h.StartRun(h.CreateWorkflow(map[string]any{"name": "metrics-audit-failure", "on_failure": "fail", "tasks": []any{
		map[string]any{"id": "step", "type": "fail", "config": map[string]any{"code": "AUDIT"}, "retry": map[string]any{"max_attempts": 1}},
		map[string]any{"id": "ai_investigation", "type": "AI_INVESTIGATION", "depends_on": []string{"step"}, "run_if": "on_failure",
			"timeout_seconds": 120, "config": map[string]any{"question": "Why did the audit run fail?"}, "retry": map[string]any{"max_attempts": 1}},
	}}), nil)
	r := h.WaitRun(md.ID, 5*time.Minute, terminalRun...)
	h.mustStatus("market-data run ("+h.describe(md.ID)+")", r.Status, "SUCCEEDED")
	h.WaitRun(failing.ID, 3*time.Minute, terminalRun...)
	h.mustStatus("AI investigation", h.Task(failing.ID, "ai_investigation").Status, "SUCCEEDED")

	// The processor refreshes its lag and freshness gauges every 15 s.
	var scrapes map[string][]*dto.MetricFamily
	deadline := time.Now().Add(45 * time.Second)
	for {
		scrapes = h.scrapeAll()
		if len(cat.Missing(scrapes)) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(3 * time.Second)
	}
	if path := os.Getenv("FF_E2E_METRICS_DUMP"); path != "" {
		writeDump(t, path, scrapes)
	}
	var problems []string
	for _, s := range sortedKeys(scrapes) {
		problems = append(problems, cat.Check(s, scrapes[s])...)
	}
	for _, m := range cat.Missing(scrapes) {
		problems = append(problems, "missing "+m)
	}
	if len(problems) > 0 {
		t.Errorf("%d catalogue problems (metrics/catalogue.yaml, 00E §11):\n  %s", len(problems), strings.Join(problems, "\n  "))
	}
	t.Logf("checked %d services: %v", len(scrapes), sortedKeys(scrapes))
}

var instanceSuffix = regexp.MustCompile(`-\d+$`)

// serviceOf maps a process name (api, scheduler, worker-1, raft-2, processor, ai-ops) to its
// catalogue service.
func serviceOf(proc string) string {
	if proc == "ai-ops" {
		return "aiops"
	}
	return instanceSuffix.ReplaceAllString(proc, "")
}

// scrapeAll reads /metrics from every process, merged per catalogue service (instances of one
// service export the same names; their series are checked together).
func (h *Harness) scrapeAll() map[string][]*dto.MetricFamily {
	h.t.Helper()
	h.mu.Lock()
	procs := slices.Clone(h.procs)
	h.mu.Unlock()
	out := map[string][]*dto.MetricFamily{}
	for _, p := range procs {
		req, err := http.NewRequestWithContext(h.t.Context(), http.MethodGet, "http://"+p.httpAddr+"/metrics", nil)
		if err != nil {
			h.t.Fatal(err)
		}
		resp, err := h.http.Do(req)
		if err != nil {
			h.t.Fatalf("scrape %s: %v", p.Name, err)
		}
		fams, err := catalogue.Parse(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			h.t.Fatalf("scrape %s: %v", p.Name, err)
		}
		s := serviceOf(p.Name)
		out[s] = mergeFamilies(out[s], fams)
	}
	return out
}

func mergeFamilies(into, fams []*dto.MetricFamily) []*dto.MetricFamily {
	for _, f := range fams {
		if i := slices.IndexFunc(into, func(g *dto.MetricFamily) bool { return g.GetName() == f.GetName() }); i >= 0 {
			into[i].Metric = append(into[i].Metric, f.Metric...)
			continue
		}
		into = append(into, f)
	}
	return into
}

// writeDump writes one line per service and metric: name, type and each label with its number
// of distinct values.
func writeDump(t *testing.T, path string, scrapes map[string][]*dto.MetricFamily) {
	t.Helper()
	var b strings.Builder
	for _, s := range sortedKeys(scrapes) {
		for _, f := range scrapes[s] {
			labels := map[string]map[string]bool{}
			for _, m := range f.GetMetric() {
				for _, lp := range m.GetLabel() {
					if labels[lp.GetName()] == nil {
						labels[lp.GetName()] = map[string]bool{}
					}
					labels[lp.GetName()][lp.GetValue()] = true
				}
			}
			var ls []string
			for l, v := range labels {
				ls = append(ls, fmt.Sprintf("%s(%d)", l, len(v)))
			}
			sort.Strings(ls)
			fmt.Fprintf(&b, "%s\t%s\t%s\t%s\n", s, f.GetName(), strings.ToLower(f.GetType().String()), strings.Join(ls, ","))
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil { //nolint:gosec // G703: the runner's own FF_E2E_METRICS_DUMP path
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil { //nolint:gosec // G703: the runner's own FF_E2E_METRICS_DUMP path
		t.Fatal(err)
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
