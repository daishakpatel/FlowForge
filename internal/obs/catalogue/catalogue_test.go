package catalogue

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
)

const yamlDoc = `
forbidden_labels: [run_id, task_id, user]
default_label_cap: 3
label_caps: {symbol: 5}
metrics:
  - {name: flowforge_jobs_total, type: counter, labels: [status], services: [scheduler], help: Jobs.}
  - {name: flowforge_wait_seconds, type: histogram, services: [scheduler, worker], help: Waits.}
  - {name: flowforge_price_age_seconds, type: gauge, labels: [symbol], services: [processor], help: Ages.}
  - {name: flowforge_rare_total, type: counter, labels: [outcome], services: [scheduler], seen_when: a lease expires, help: Rare.}
`

func load(t *testing.T, doc string) *Catalogue {
	t.Helper()
	path := filepath.Join(t.TempDir(), "catalogue.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func parse(t *testing.T, text string) []*dto.MetricFamily {
	t.Helper()
	fams, err := Parse(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	return fams
}

const good = `# TYPE flowforge_jobs_total counter
flowforge_jobs_total{status="ok"} 3
# TYPE flowforge_wait_seconds histogram
flowforge_wait_seconds_bucket{le="1"} 1
flowforge_wait_seconds_bucket{le="+Inf"} 1
flowforge_wait_seconds_sum 0.5
flowforge_wait_seconds_count 1
# TYPE go_goroutines gauge
go_goroutines{run_id="ignored: not ours"} 7
`

func TestCheck_AcceptsAConformingScrape(t *testing.T) {
	c := load(t, yamlDoc)
	if p := c.Check("scheduler", parse(t, good)); len(p) != 0 {
		t.Fatalf("problems %v", p)
	}
}

func TestCheck_FindsEachViolation(t *testing.T) {
	c := load(t, yamlDoc)
	for name, tc := range map[string]struct{ service, text, want string }{
		"undeclared":    {"scheduler", "# TYPE flowforge_new_total counter\nflowforge_new_total 1\n", "not in the catalogue"},
		"wrong service": {"worker", "# TYPE flowforge_jobs_total counter\nflowforge_jobs_total{status=\"ok\"} 1\n", "not listed for worker"},
		"wrong type":    {"scheduler", "# TYPE flowforge_jobs_total gauge\nflowforge_jobs_total{status=\"ok\"} 1\n", "type gauge"},
		"extra label":   {"scheduler", "# TYPE flowforge_jobs_total counter\nflowforge_jobs_total{status=\"ok\",queue=\"q\"} 1\n", "labels [queue status]"},
		// The temporary bad label of 08.02 §8: an id as a label is caught however it got there.
		"forbidden label": {"scheduler", "# TYPE flowforge_jobs_total counter\nflowforge_jobs_total{status=\"ok\",run_id=\"run_1\"} 1\n", "forbidden label run_id"},
		"over the default cap": {"scheduler", "# TYPE flowforge_jobs_total counter\n" +
			"flowforge_jobs_total{status=\"a\"} 1\nflowforge_jobs_total{status=\"b\"} 1\n" +
			"flowforge_jobs_total{status=\"c\"} 1\nflowforge_jobs_total{status=\"d\"} 1\n", "status has 4 values, over its cap of 3"},
		"over a label's own cap": {"processor", "# TYPE flowforge_price_age_seconds gauge\n" + symbols(6), "symbol has 6 values, over its cap of 5"},
	} {
		t.Run(name, func(t *testing.T) {
			p := c.Check(tc.service, parse(t, tc.text))
			if len(p) != 1 || !strings.Contains(p[0], tc.want) {
				t.Fatalf("problems %v, want one containing %q", p, tc.want)
			}
		})
	}
	if p := c.Check("processor", parse(t, "# TYPE flowforge_price_age_seconds gauge\n"+symbols(5))); len(p) != 0 {
		t.Errorf("5 symbols are within the cap: %v", p)
	}
}

func symbols(n int) string {
	var b strings.Builder
	for i := range n {
		b.WriteString("flowforge_price_age_seconds{symbol=\"S" + string(rune('A'+i)) + "\"} 1\n")
	}
	return b.String()
}

func TestMissing_NamesUnseenMetricsOfTheScrapedServices(t *testing.T) {
	c := load(t, yamlDoc)
	seen := map[string][]*dto.MetricFamily{"scheduler": parse(t, good)}
	// The worker was not scraped and flowforge_rare_total is seen only after an event: neither is missing.
	if m := c.Missing(seen); len(m) != 0 {
		t.Errorf("missing %v", m)
	}
	seen["worker"] = nil
	if m := c.Missing(seen); len(m) != 1 || m[0] != "worker: flowforge_wait_seconds" {
		t.Errorf("missing %v, want the worker's flowforge_wait_seconds", m)
	}
}

func TestHas_KnowsHistogramSeries(t *testing.T) {
	c := load(t, yamlDoc)
	for _, n := range []string{"flowforge_jobs_total", "flowforge_wait_seconds_bucket", "flowforge_wait_seconds_count", "flowforge_wait_seconds_sum"} {
		if !c.Has(n) {
			t.Errorf("Has(%q) = false", n)
		}
	}
	for _, n := range []string{"flowforge_jobs", "flowforge_jobs_total_bucket", "flowforge_wait"} {
		if c.Has(n) {
			t.Errorf("Has(%q) = true", n)
		}
	}
}

func TestLoad_RejectsABadCatalogue(t *testing.T) {
	for name, doc := range map[string]string{
		"duplicate":       "metrics:\n  - {name: flowforge_a_total, type: counter, services: [api]}\n  - {name: flowforge_a_total, type: counter, services: [api]}\n",
		"forbidden label": "forbidden_labels: [run_id]\nmetrics:\n  - {name: flowforge_a_total, type: counter, labels: [run_id], services: [api]}\n",
		"unknown type":    "metrics:\n  - {name: flowforge_a, type: summary_ish, services: [api]}\n",
		"no service":      "metrics:\n  - {name: flowforge_a_total, type: counter}\n",
		"counter name":    "metrics:\n  - {name: flowforge_a, type: counter, services: [api]}\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "c.yaml")
			if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(path); err == nil {
				t.Error("Load accepted it")
			}
		})
	}
}

// TestRepositoryCatalogue: the committed catalogue loads and is not truncated.
func TestRepositoryCatalogue(t *testing.T) {
	c, err := Load(filepath.Join("..", "..", "..", "metrics", "catalogue.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Metrics) < 50 {
		t.Errorf("%d metrics; the catalogue looks truncated", len(c.Metrics))
	}
}

func TestCheckExpr_FindsUnknownNames(t *testing.T) {
	c := load(t, yamlDoc+"external_metrics: [up, kafka_consumergroup_lag]\n")
	rules := map[string]bool{"flowforge:jobs:rate5m": true}
	ok := `sum by (status) (rate(flowforge_jobs_total{job=~"$job",status="flowforge_typo_in_a_string"}[$__rate_interval]))` +
		` / on() flowforge:jobs:rate5m + histogram_quantile(0.95, flowforge_wait_seconds_bucket) + up + kafka_consumergroup_lag`
	if p := c.CheckExpr(ok, rules); len(p) != 0 {
		t.Fatalf("valid expression: %v", p)
	}
	for expr, want := range map[string]string{
		`rate(flowforge_jobs_totl[5m])`:      "flowforge_jobs_totl", // the typo case (08.02 §8)
		`flowforge_price_age_seconds_bucket`: "flowforge_price_age_seconds_bucket",
		`flowforge:jobs:rate1h`:              "flowforge:jobs:rate1h", // no such recording rule
		`kafka_consumergroup_lagg`:           "kafka_consumergroup_lagg",
		`sum(pg_up)`:                         "pg_up",
	} {
		p := c.CheckExpr(expr, rules)
		if len(p) != 1 || !strings.Contains(p[0], want) {
			t.Errorf("%s: problems %v, want one naming %s", expr, p, want)
		}
	}
}
