package dashboards

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/daishakpatel/flowforge/internal/obs/catalogue"
)

const (
	alertsFile  = "../../../deploy/prometheus/alerts.yml"
	alertTests  = "../../../deploy/prometheus/tests"
	runbookDir  = "../../../docs/runbooks"
	runbookBase = "https://github.com/daishakpatel/flowforge/blob/main/docs/runbooks/"
)

// requiredAlerts are the conditions task 08.03 §4 names (NFR-OBS-05).
var requiredAlerts = []string{
	"SchedulerNoLeader", "SchedulerLeaderFlapping", "RaftNoLeader", "RaftQuorumLost", "RaftCommitLag",
	"WorkerLeaseExpirySpike", "TaskFailureRateHigh", "OutboxBacklogGrowing", "OutboxOldestAgeHigh",
	"KafkaConsumerLagGrowing", "MarketDataStale", "StreamBackpressureSustained", "DLQRateHigh",
	"DBLatencyHigh", "DBPoolExhausted", "AIServiceDown", "ApprovalsPendingTooLong", "ServiceDown",
}

type alertRule struct {
	Alert       string            `yaml:"alert"`
	Expr        string            `yaml:"expr"`
	For         string            `yaml:"for"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

func loadAlerts(t *testing.T) []alertRule {
	t.Helper()
	raw, err := os.ReadFile(alertsFile)
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Groups []struct {
			Rules []alertRule `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	var out []alertRule
	for _, g := range f.Groups {
		out = append(out, g.Rules...)
	}
	return out
}

// TestAlertRules (08.03 §8, the alert→runbook checker): every alert has a page or ticket
// severity, a summary and a runbook_url that names an existing docs/runbooks file, and uses
// only catalogued metrics; every condition the task requires is there.
func TestAlertRules(t *testing.T) {
	cat, err := catalogue.Load(catFile)
	if err != nil {
		t.Fatal(err)
	}
	rules, err := LoadRules(rulesFile)
	if err != nil {
		t.Fatal(err)
	}
	recording := map[string]bool{}
	for name := range rules {
		recording[name] = true
	}
	seen := map[string]bool{}
	for _, r := range loadAlerts(t) {
		if r.Alert == "" {
			t.Errorf("a rule without an alert name (expr %q); alerts.yml holds alerts only", r.Expr)
			continue
		}
		if seen[r.Alert] {
			t.Errorf("%s: defined twice", r.Alert)
		}
		seen[r.Alert] = true
		if s := r.Labels["severity"]; s != "page" && s != "ticket" {
			t.Errorf("%s: severity %q, want page or ticket", r.Alert, s)
		}
		if r.Annotations["summary"] == "" {
			t.Errorf("%s: no summary annotation", r.Alert)
		}
		if p := runbookPath(r.Annotations["runbook_url"]); p == "" {
			t.Errorf("%s: runbook_url %q is not a .md file under %s", r.Alert, r.Annotations["runbook_url"], runbookBase)
		} else if _, err := os.Stat(filepath.Join(runbookDir, p)); err != nil {
			t.Errorf("%s: runbook %s does not exist", r.Alert, p)
		}
		for _, p := range cat.CheckExpr(r.Expr, recording) {
			t.Errorf("%s: %s", r.Alert, p)
		}
	}
	for _, name := range requiredAlerts {
		if !seen[name] {
			t.Errorf("required alert %s is missing", name)
		}
	}
}

// runbookPath is the docs/runbooks file a runbook_url names ("" when it names none).
func runbookPath(url string) string {
	rest, ok := strings.CutPrefix(url, runbookBase)
	rest, _, _ = strings.Cut(rest, "#")
	if !ok || !strings.HasSuffix(rest, ".md") || strings.Contains(rest, "/") {
		return ""
	}
	return rest
}

// TestAlertRules_EveryAlertIsTestedBothWays (08.03 §8): each alert has a promtool case where it
// fires and one where it must not.
func TestAlertRules_EveryAlertIsTestedBothWays(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(alertTests, "*.yml"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no promtool tests in %s (%v)", alertTests, err)
	}
	fires, quiet := map[string]bool{}, map[string]bool{}
	for _, file := range files {
		raw, err := os.ReadFile(file) //nolint:gosec // a repository file
		if err != nil {
			t.Fatal(err)
		}
		var f struct {
			RuleFiles []string `yaml:"rule_files"`
			Tests     []struct {
				AlertRuleTest []struct {
					Alertname string `yaml:"alertname"`
					ExpAlerts []any  `yaml:"exp_alerts"`
				} `yaml:"alert_rule_test"`
			} `yaml:"tests"`
		}
		if err := yaml.Unmarshal(raw, &f); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if !slices.Equal(f.RuleFiles, []string{"../alerts.yml"}) {
			t.Errorf("%s: rule_files %v, want [../alerts.yml]", file, f.RuleFiles)
		}
		for _, tc := range f.Tests {
			for _, a := range tc.AlertRuleTest {
				if len(a.ExpAlerts) > 0 {
					fires[a.Alertname] = true
				} else {
					quiet[a.Alertname] = true
				}
			}
		}
	}
	for _, r := range loadAlerts(t) {
		if !fires[r.Alert] {
			t.Errorf("%s: no promtool case where it fires", r.Alert)
		}
		if !quiet[r.Alert] {
			t.Errorf("%s: no promtool case where it must not fire", r.Alert)
		}
	}
}
