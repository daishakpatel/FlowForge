package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testMatrix() matrix {
	return matrix{
		Suites: []suite{
			{Key: "chaos", Name: "System chaos", Task: "09.04", Results: "chaos.json", Report: "chaos-report.md"},
			{Key: "phase3", Name: "Workflow engine gate", Task: "03.09", Report: "phase3-gate.md"},
		},
		Rows: []matrixRow{
			{Row: "Postgres down", Fault: "pg cut", Expected: "503s", Recovery: "heal",
				Evidence: []ref{{Suite: "chaos", ID: "M1"}}, Cited: []string{"TestDatabasePause (phase3)"}},
			{Row: "Kafka down", Fault: "no broker", Expected: "backlog", Recovery: "drain",
				Evidence: []ref{{Suite: "chaos", ID: "M4"}}},
			{Row: "Prometheus down", Fault: "-", Expected: "limitations", Recovery: "-", Cited: []string{"test_x"}},
		},
	}
}

func testResults(m4Pass bool) map[string]Results {
	passed := 3
	if !m4Pass {
		passed = 2
	}
	return map[string]Results{"chaos": {Scenarios: []Scenario{
		{ID: "M1", Runs: 3, Passed: 3, Pass: true, Observed: "readyz 503 | then ok"},
		{ID: "M4", Runs: 3, Passed: passed, Pass: m4Pass, Observed: "backlog drained"},
	}}}
}

func TestConsolidated_JudgesRowsOnTheirScenarios(t *testing.T) {
	md, err := consolidated(testMatrix(), testResults(true))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"**Result: 2 of 2 judged rows pass; 1 row relies on cited tests only.**",
		"| Postgres down | pg cut | 503s | heal | [chaos M1](chaos-report.md) 3/3; cited: TestDatabasePause (phase3) | readyz 503 \\| then ok | pass |",
		"| Prometheus down | - | limitations | - | cited: test_x |  | cited |",
		"| Workflow engine gate | 03.09 | [phase3-gate.md](phase3-gate.md) | cited |",
		"| System chaos | 09.04 | [chaos-report.md](chaos-report.md) | 2 of 2 |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report lacks %q:\n%s", want, md)
		}
	}
}

func TestConsolidated_AFailedScenarioFailsItsRow(t *testing.T) {
	md, err := consolidated(testMatrix(), testResults(false))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(md, "[chaos M4](chaos-report.md) 2/3 | backlog drained | **FAIL** |") ||
		!strings.Contains(md, "**Result: 1 of 2 judged rows pass; 1 row relies on cited tests only.**") {
		t.Errorf("a failed scenario did not fail its row:\n%s", md)
	}
}

func TestConsolidated_UnknownScenarioIsAnError(t *testing.T) {
	m := testMatrix()
	m.Rows[0].Evidence = []ref{{Suite: "chaos", ID: "M9"}}
	if _, err := consolidated(m, testResults(true)); err == nil || !strings.Contains(err.Error(), "chaos M9") {
		t.Fatalf("err = %v, want one naming chaos M9", err)
	}
	m.Rows[0].Evidence = []ref{{Suite: "nope", ID: "M1"}}
	if _, err := consolidated(m, testResults(true)); err == nil || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("err = %v, want one naming the unknown suite", err)
	}
}

func TestConsolidate_ReadsTheMatrixAndResultsBesideIt(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("chaos.json", `{"scenarios":[{"id":"M1","runs":1,"passed":1,"pass":true,"observed":"ok"}]}`)
	write("matrix.json", `{"suites":[{"key":"chaos","name":"System chaos","task":"09.04","results":"chaos.json","report":"chaos-report.md"}],
		"rows":[{"row":"Postgres down","fault":"f","expected":"e","recovery":"r","evidence":[{"suite":"chaos","id":"M1"}]}]}`)
	out := filepath.Join(dir, "fault-report.md")
	if err := consolidate(filepath.Join(dir, "matrix.json"), out); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(out) //nolint:gosec // the test's own file
	if err != nil || !strings.Contains(string(raw), "**Result: 1 of 1 judged rows pass.**") {
		t.Fatalf("report %q, err %v", raw, err)
	}
}
