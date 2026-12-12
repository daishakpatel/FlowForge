package dashboards

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/daishakpatel/flowforge/internal/obs/catalogue"
)

const (
	committed = "../../../deploy/grafana/dashboards"
	rulesFile = "../../../deploy/prometheus/recording.yml"
	catFile   = "../../../metrics/catalogue.yaml"
)

func TestGenerate_NineDeterministicDashboards(t *testing.T) {
	a, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	b, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 9 {
		t.Fatalf("%d dashboards, want 9", len(a))
	}
	uids := map[string]bool{}
	for name, doc := range a {
		if !bytes.Equal(doc, b[name]) {
			t.Errorf("%s differs between two runs", name)
		}
		var d map[string]any
		if err := json.Unmarshal(doc, &d); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		uid, _ := d["uid"].(string)
		if uid == "" || uids[uid] {
			t.Errorf("%s: uid %q is empty or not unique", name, uid)
		}
		uids[uid] = true
		if _, ok := d["id"]; ok {
			t.Errorf("%s: carries a volatile id", name)
		}
		vars := []string{}
		for _, v := range d["templating"].(map[string]any)["list"].([]any) {
			vars = append(vars, v.(map[string]any)["name"].(string))
		}
		if !slices.Contains(vars, "job") || !slices.Contains(vars, "instance") {
			t.Errorf("%s: template variables %v, want job and instance", name, vars)
		}
		if len(d["links"].([]any)) == 0 || len(d["annotations"].(map[string]any)["list"].([]any)) < 3 {
			t.Errorf("%s: wants dashboard links and the leader-change annotations", name)
		}
		ids := map[float64]bool{}
		for _, p := range d["panels"].([]any) {
			p := p.(map[string]any)
			id := p["id"].(float64)
			if ids[id] || len(p["targets"].([]any)) == 0 {
				t.Errorf("%s: panel %q has a repeated id or no query", name, p["title"])
			}
			ids[id] = true
		}
	}
	if !strings.Contains(string(a["marketdata.json"]), `"name": "symbol"`) {
		t.Error("the market-data dashboard has no symbol variable")
	}
}

// TestCommittedDashboardsAreCurrent: deploy/grafana/dashboards is what Generate writes (make dashboards).
func TestCommittedDashboardsAreCurrent(t *testing.T) {
	gen, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(committed, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(gen) {
		t.Errorf("%d committed dashboards, %d generated: run make dashboards", len(files), len(gen))
	}
	for name, doc := range gen {
		got, err := os.ReadFile(filepath.Join(committed, name)) //nolint:gosec // a fixed repository path
		if err != nil || !bytes.Equal(got, doc) {
			t.Errorf("%s is not what the generator writes (%v): run make dashboards", name, err)
		}
	}
}

// TestDashboardsUseCatalogueMetrics: every query of every committed dashboard, and every recording
// rule, names only catalogue metrics, recording rules and listed exporter metrics.
func TestDashboardsUseCatalogueMetrics(t *testing.T) {
	cat, err := catalogue.Load(catFile)
	if err != nil {
		t.Fatal(err)
	}
	rules, err := LoadRules(rulesFile)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for name, expr := range rules {
		names[name] = true
		for _, p := range cat.CheckExpr(expr, nil) {
			t.Errorf("recording rule %s: %s", name, p)
		}
	}
	files, _ := filepath.Glob(filepath.Join(committed, "*.json"))
	for _, f := range files {
		doc, err := os.ReadFile(f) //nolint:gosec // a fixed repository path
		if err != nil {
			t.Fatal(err)
		}
		exprs, err := Exprs(doc)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range exprs {
			for _, p := range cat.CheckExpr(e, names) {
				t.Errorf("%s: %s", filepath.Base(f), p)
			}
		}
	}
}

// TestExprs_FindsEveryQuery: panel targets, annotations and variable queries are all checked, so a
// typo anywhere is caught (the negative case of 08.02 §8).
func TestExprs_FindsEveryQuery(t *testing.T) {
	doc := []byte(`{"annotations":{"list":[{"expr":"increase(flowforge_leader_changes_total[1m]) > 0"}]},
		"panels":[{"targets":[{"expr":"rate(flowforge_tasks_totl[5m])"}]}],
		"templating":{"list":[{"definition":"label_values(up, job)","query":{"query":"label_values(up, job)"}}]}}`)
	exprs, err := Exprs(doc)
	if err != nil {
		t.Fatal(err)
	}
	if len(exprs) != 3 {
		t.Fatalf("exprs %q, want the annotation, the target and the variable query", exprs)
	}
	cat, err := catalogue.Load(catFile)
	if err != nil {
		t.Fatal(err)
	}
	var problems []string
	for _, e := range exprs {
		problems = append(problems, cat.CheckExpr(e, nil)...)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "flowforge_tasks_totl") {
		t.Errorf("problems %v, want only the typo", problems)
	}
}
