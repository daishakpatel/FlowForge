//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/obs/logaudit"
)

// Seeded fake secrets (08.03 §5: fake, clearly marked). They enter through a failing task's
// message, a request's bearer key, a query string, a refused body and the AI investigation's
// question; none may reach any log.
const (
	fakeKey      = "ff_auditfake_FAKEFAKEFAKEFAKEFAKE0000" //nolint:gosec // G101: a fake key the log audit seeds
	fakePassword = "FAKE-audit-password-0000"              //nolint:gosec // G101: a fake password the log audit seeds
)

// TestLogAudit (08.03 §8, make log-audit): the whole platform (Raft coordination, the market-data
// pipeline, the real AI service in mock mode) runs with JSON logs and tracing on, through a
// market-data run, a failing run the AI investigates and requests carrying seeded secrets. Then
// every process's log is audited (internal/obs/logaudit): each line valid against
// schemas/logs/log-line.schema.json, no seeded secret anywhere, every trace_id/span_id an exported
// span, and the AI service's lines in the failing run's own trace.
func TestLogAudit(t *testing.T) {
	python := aiServicePython(t)
	endpoint, col := startCollector(t)
	h := NewRaftEnv(t, map[string]string{"FF_LOG_FORMAT": "json", "OTEL_EXPORTER_OTLP_ENDPOINT": endpoint,
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": col.httpEndpoint(t)})
	k := startKafka(t)
	h.startMarketData(k)
	h.StartAPI()
	h.startAIService(python)
	h.StartScheduler()
	h.StartWorker("worker-1", 4)

	secretMsg := "connect to db failed: password=" + fakePassword + " key " + fakeKey
	md := h.StartRun(h.createFromYAML("market-data-hourly.yaml"), nil)
	failing := h.StartRun(h.CreateWorkflow(map[string]any{"name": "log-audit-failure", "on_failure": "fail", "tasks": []any{
		map[string]any{"id": "step", "type": "fail", "config": map[string]any{"code": "AUDIT", "message": secretMsg}, "retry": map[string]any{"max_attempts": 1}},
		map[string]any{"id": "ai_investigation", "type": "AI_INVESTIGATION", "depends_on": []string{"step"}, "run_if": "on_failure",
			"timeout_seconds": 120, "config": map[string]any{"question": "Why did it fail? token=" + fakeKey}, "retry": map[string]any{"max_attempts": 1}},
	}}), nil)
	if code, _, err := h.Do("GET", "/api/v1/runs", nil, nil, "Authorization", "Bearer "+fakeKey); err != nil || code != 401 {
		t.Fatalf("a bad key: %d %v", code, err)
	}
	_, _, _ = h.Do("GET", "/api/v1/runs?password="+fakePassword, nil, nil)
	_, _, _ = h.Do("POST", "/api/v1/workflows", []byte(`{"name": "x", "password": "`+fakePassword+`"`), nil)

	h.mustStatus("market-data run ("+h.describe(md.ID)+")", h.WaitRun(md.ID, 5*time.Minute, terminalRun...).Status, "SUCCEEDED")
	h.WaitRun(failing.ID, 3*time.Minute, terminalRun...)
	h.mustStatus("AI investigation", h.Task(failing.ID, "ai_investigation").Status, "SUCCEEDED")
	var tp string
	if err := h.DB.QueryRow(t.Context(), `SELECT trace_context FROM workflow_runs WHERE id = $1`, failing.ID).Scan(&tp); err != nil {
		t.Fatal(err)
	}
	runTrace := strings.Split(tp, "-")[1]

	// A graceful stop flushes each process's last spans, so every logged span id can be found.
	h.mu.Lock()
	procs := slices.Clone(h.procs)
	h.mu.Unlock()
	for _, p := range slices.Backward(procs) { // the Raft nodes, started first, stop last
		h.Stop(p)
	}
	exported := map[[2]string]bool{}
	col.mu.Lock()
	for _, s := range col.spans {
		exported[[2]string{s.traceID, s.spanID}] = true
	}
	col.mu.Unlock()

	// The seeded values plus the run's real credentials, which do reach a log line (each process's
	// "starting" config dump) and must be masked there: this is what makes the check bite.
	a, err := logaudit.New([]string{fakeKey, fakePassword, h.AdminKey, h.workerKey, aiServiceKey, h.aiToken})
	if err != nil {
		t.Fatal(err)
	}
	a.Spans = func(tr, sp string) bool { return exported[[2]string{tr, sp}] }
	for _, p := range procs {
		f, err := os.Open(p.logPath)
		if err != nil {
			t.Fatal(err)
		}
		rep := a.Audit(f)
		_ = f.Close()
		if rep.Lines == 0 {
			t.Errorf("%s: no JSON log lines", p.Name)
		}
		for i, prob := range rep.Problems {
			if i == 10 {
				t.Errorf("%s: %d more problems", p.Name, len(rep.Problems)-10)
				break
			}
			t.Errorf("%s: %s", p.Name, prob)
		}
	}
	// The audit is not vacuous: the API's and the AI service's request lines joined traces, and
	// the AI service's lines for the investigation are in the failing run's own trace.
	for name, want := range map[string]string{"api": `"trace_id":"`, "ai-ops": `"trace_id": "` + runTrace + `"`} {
		raw, err := os.ReadFile(filepath.Join(h.logDir, name+".log")) //nolint:gosec // G304: the harness's own process logs
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), want) {
			t.Errorf("%s: no log line with %s", name, want)
		}
	}
}
