//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
)

// pid is the process id of p's current incarnation, or 0.
func (p *Proc) pid() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

// TestUIIncidentLoop_StallReportApproveRecover is the 07.03 phase gate: the 06.07 stack (FlowForge,
// the market-data pipeline with its processor paused, the AI service in mock mode), driven through
// the dashboard by web/e2e/incident-loop.spec.ts: the run fails over to its failure branch, the AI
// report shows, an operator approves its retry_task, the run recovers. Screenshots go to
// $FF_WEB_E2E_SCREENSHOTS (default web/test-results/incident-loop).
func TestUIIncidentLoop_StallReportApproveRecover(t *testing.T) {
	if os.Getenv("FF_E2E_UI") != "1" {
		t.Skip("the dashboard incident loop runs with FF_E2E_UI=1 (make test-e2e-ui; needs uv, and npm ci plus npx playwright install chromium in web/)")
	}
	python := aiServicePython(t)
	h := New(t)
	k := startKafka(t)
	md := h.startMarketData(k)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(healthy.Close)
	h.WorkerEnv["FF_PROCESSOR_READY_URL"] = healthy.URL + "/readyz" // a hung consumer still passes its health check
	h.Pause(md.processor)
	t.Cleanup(func() { md.processor.signal(syscall.SIGCONT) }) // the spec resumes it; this covers a failure before that
	h.StartAPI()
	h.startAIService(python)
	h.StartScheduler()
	h.StartWorker("worker-1", 4)
	def := h.createFromYAML("market-data-demo.yaml")

	shots := os.Getenv("FF_WEB_E2E_SCREENSHOTS")
	if shots == "" {
		shots = repoFile(filepath.Join("web", "test-results", "incident-loop"))
	}
	pw := exec.CommandContext(t.Context(), "npx", "playwright", "test", "e2e/incident-loop.spec.ts")
	pw.Dir = repoFile("web")
	pw.Env = append(os.Environ(),
		"FF_WEB_API_URL="+h.APIURL,
		"FF_WEB_E2E_KEY="+h.apiKey("e2e-ui", "operator"),
		"FF_WEB_E2E_AI_DEFINITION="+def,
		fmt.Sprintf("FF_WEB_E2E_MD_RESUME=kill -CONT %d", md.processor.pid()),
		"FF_WEB_E2E_SCREENSHOTS="+shots,
	)
	pw.Stdout, pw.Stderr = os.Stdout, os.Stderr
	if err := pw.Run(); err != nil {
		t.Fatalf("playwright e2e/incident-loop.spec.ts: %v (trace: web/test-results)", err)
	}
	h.AssertHealthy()
}
