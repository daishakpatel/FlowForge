//go:build ignore

// check-dashboards (task 08.02).
//
//	go run scripts/ci/check-dashboards.go -write
//	    regenerates deploy/grafana/dashboards from internal/obs/dashboards (make dashboards).
//	go run scripts/ci/check-dashboards.go -grafana http://127.0.0.1:3000 -prometheus http://127.0.0.1:9090
//	    the live smoke check (make obs-smoke): Grafana provisioned the nine dashboards and its
//	    datasource is healthy; Prometheus accepts every dashboard and recording-rule query; and the
//	    key series are above zero.
//
// The static checks (no drift, only catalogue metrics, the typo case) are the internal/obs/dashboards
// tests, so make test runs them.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/daishakpatel/flowforge/internal/obs/dashboards"
)

// keySeries must each be above zero once the stack ran a workload (scripts/dev/obs-smoke.sh).
var keySeries = []string{
	`sum(up{job="api"})`,
	`sum(up{job="scheduler"})`,
	`sum(up{job="raft"})`,
	`sum(up{job="worker"})`,
	`sum(up{job="aiops"})`,
	`sum(up{job="postgres"})`,
	`max(flowforge_raft_is_leader)`,
	`max(flowforge_scheduler_is_leader)`,
	`max(flowforge_workers_registered)`,
	`sum(flowforge_workflows_started_total)`,
	`sum(flowforge_http_requests_total)`,
	`sum(flowforge_task_duration_seconds_count)`,
	`count(flowforge:http_requests:rate5m)`,
}

var client = &http.Client{Timeout: 15 * time.Second}

func main() {
	write := flag.Bool("write", false, "regenerate the dashboard files")
	dir := flag.String("dir", "deploy/grafana/dashboards", "the dashboards directory")
	rules := flag.String("rules", "deploy/prometheus/recording.yml", "the recording rules")
	grafana := flag.String("grafana", "", "Grafana URL for the live check")
	prom := flag.String("prometheus", "", "Prometheus URL for the live check")
	flag.Parse()
	switch {
	case *write:
		docs, err := dashboards.Generate()
		if err != nil {
			log.Fatal(err)
		}
		for name, doc := range docs {
			if err := os.WriteFile(filepath.Join(*dir, name), doc, 0o644); err != nil { //nolint:gosec // dashboards are public config
				log.Fatal(err)
			}
		}
		fmt.Printf("wrote %d dashboards to %s\n", len(docs), *dir)
	case *grafana != "" && *prom != "":
		problems := checkGrafana(*grafana)
		problems = append(problems, checkPrometheus(*prom, *dir, *rules)...)
		for _, p := range problems {
			fmt.Println(p)
		}
		if len(problems) > 0 {
			log.Fatalf("%d problems", len(problems))
		}
		fmt.Println("Grafana and Prometheus pass the smoke check")
	default:
		log.Fatal("usage: check-dashboards -write | -grafana URL -prometheus URL")
	}
}

// checkGrafana: the provisioned dashboards are exactly the generated ones, and the datasource is
// healthy. The admin password is FF_DEV_GRAFANA_PASSWORD (default admin, dev only).
func checkGrafana(base string) []string {
	var problems []string
	docs, err := dashboards.Generate()
	if err != nil {
		return []string{err.Error()}
	}
	var want []string
	for _, doc := range docs {
		var d struct{ UID string }
		_ = json.Unmarshal(doc, &d)
		want = append(want, d.UID)
	}
	var found []struct{ UID string }
	if err := get(base+"/api/search?type=dash-db&tag=flowforge", &found); err != nil {
		return []string{"grafana: " + err.Error()}
	}
	var got []string
	for _, f := range found {
		got = append(got, f.UID)
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		problems = append(problems, fmt.Sprintf("grafana: dashboards %v, want %v", got, want))
	}
	var health struct{ Status, Message string }
	if err := get(base+"/api/datasources/uid/prometheus/health", &health); err != nil || health.Status != "OK" {
		problems = append(problems, fmt.Sprintf("grafana: datasource prometheus is not healthy: %v %s", err, health.Message))
	}
	return problems
}

var grafanaFunc = regexp.MustCompile(`^(label_values|query_result)\((.*)\)$`)

// checkPrometheus runs every dashboard and recording-rule query (Prometheus rejects bad syntax) and
// the key series.
func checkPrometheus(base, dir, rulesFile string) []string {
	var exprs []string
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	for _, f := range files {
		doc, err := os.ReadFile(f) //nolint:gosec // a repository path
		if err != nil {
			return []string{err.Error()}
		}
		e, err := dashboards.Exprs(doc)
		if err != nil {
			return []string{f + ": " + err.Error()}
		}
		exprs = append(exprs, e...)
	}
	rules, err := dashboards.LoadRules(rulesFile)
	if err != nil {
		return []string{err.Error()}
	}
	for _, e := range rules {
		exprs = append(exprs, e)
	}
	vars := strings.NewReplacer("$__rate_interval", "1m", "$job", ".*", "$instance", ".*", "$symbol", ".*")
	var problems []string
	for _, e := range exprs {
		e = vars.Replace(e)
		if m := grafanaFunc.FindStringSubmatch(e); m != nil { // Grafana functions, not PromQL
			e = m[2]
			if m[1] == "label_values" {
				e = e[:strings.LastIndex(e, ",")] // label_values(expr, label) → expr
			}
		}
		if _, err := query(base, e); err != nil {
			problems = append(problems, fmt.Sprintf("prometheus rejects %q: %v", e, err))
		}
	}
	for _, e := range keySeries {
		v, err := query(base, e)
		if err != nil || v <= 0 {
			problems = append(problems, fmt.Sprintf("key series %s = %v (%v), want > 0", e, v, err))
		}
	}
	return problems
}

// query runs an instant query and returns the first sample's value (0 with no sample).
func query(base, expr string) (float64, error) {
	var r struct {
		Status, Error string
		Data          struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		}
	}
	if err := get(base+"/api/v1/query?query="+url.QueryEscape(expr), &r); err != nil && r.Error == "" {
		return 0, err
	}
	if r.Status != "success" {
		return 0, fmt.Errorf("%s", r.Error)
	}
	if len(r.Data.Result) == 0 {
		return 0, nil
	}
	var v float64
	s, _ := r.Data.Result[0].Value[1].(string)
	_, err := fmt.Sscan(s, &v)
	return v, err
}

func get(u string, out any) error {
	req, err := http.NewRequest(http.MethodGet, u, nil) //nolint:noctx // bounded by the client timeout; a CLI
	if err != nil {
		return err
	}
	if strings.Contains(u, "/api/datasources") { // needs an admin; anonymous viewers do the rest
		pw := os.Getenv("FF_DEV_GRAFANA_PASSWORD")
		if pw == "" {
			pw = "admin" // the Compose dev default
		}
		req.SetBasicAuth("admin", pw)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("GET %s: %s: %w", u, resp.Status, err)
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("GET %s: %s", u, resp.Status)
	}
	return nil
}
