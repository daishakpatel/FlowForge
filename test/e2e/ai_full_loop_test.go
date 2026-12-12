//go:build e2e

package e2e

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"
)

const aiServiceKey = "e2e-ai-service-key" //nolint:gosec // G101: a test-only key between the workers and the AI service

// aiServicePython is the AI service's interpreter, synced from uv.lock. The full loop needs uv and
// Python, which the regular e2e job does not install: it runs with FF_E2E_AI_SERVICE=1 (make
// test-e2e-ai; nightly), and is skipped otherwise.
func aiServicePython(t *testing.T) string {
	t.Helper()
	if os.Getenv("FF_E2E_AI_SERVICE") != "1" {
		t.Skip("the full AI loop runs with FF_E2E_AI_SERVICE=1 (make test-e2e-ai; the nightly ai-full-loop job)")
	}
	sync := exec.CommandContext(t.Context(), "uv", "sync", "--frozen", "--no-dev")
	sync.Dir = repoFile("services/aiops")
	if out, err := sync.CombinedOutput(); err != nil {
		t.Fatalf("uv sync: %v\n%s", err, out)
	}
	return repoFile("services/aiops/.venv/bin/python")
}

// startAIService runs the real AI service (services/aiops) in mock mode against the harness's API,
// with an ai-readonly key, and points the workers started afterwards at it.
func (h *Harness) startAIService(python string) *Proc {
	h.t.Helper()
	addr := freeAddr(h.t)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		h.t.Fatal(err)
	}
	h.aiToken = h.apiKey("e2e-ai", "ai-readonly")
	p := h.startCommand("ai-ops", python,
		[]string{"-m", "uvicorn", "--factory", "aiops.api.main:build", "--host", host, "--port", port}, addr,
		map[string]string{
			"AI_MODE": "mock", "AI_FLOWFORGE_URL": h.APIURL, "AI_FLOWFORGE_TOKEN": h.aiToken,
			"FF_AI_SERVICE_KEY": aiServiceKey, "AI_LOG_LEVEL": "info",
		})
	if h.WorkerEnv == nil {
		h.WorkerEnv = map[string]string{}
	}
	h.WorkerEnv["FF_AI_URL"] = "http://" + addr
	h.WorkerEnv["FF_AI_TOKEN"] = aiServiceKey
	return p
}

// TestAIFullLoop_StallToRecovery (06.07 phase gate): market data stalls, the workflow fails, the
// real AI service (mock mode: its model answers from the evidence) reports and proposes retrying
// the failed task, an operator approves, FlowForge retries it once the processor is back, and the
// run succeeds.
func TestAIFullLoop_StallToRecovery(t *testing.T) {
	python := aiServicePython(t)
	h := New(t)
	k := startKafka(t)
	md := h.startMarketData(k)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(healthy.Close)
	h.WorkerEnv["FF_PROCESSOR_READY_URL"] = healthy.URL + "/readyz" // a hung consumer still passes its health check
	h.Pause(md.processor)
	paused := true
	t.Cleanup(func() {
		if paused {
			h.Resume(md.processor) // before the harness stops its processes
		}
	})
	h.StartAPI()
	h.startAIService(python)
	h.StartScheduler()
	h.StartWorker("worker-1", 4)

	// Stall → failure → investigation → report and approval request.
	run := h.StartRun(h.createFromYAML("market-data-demo.yaml"), nil)
	r := h.WaitRun(run.ID, 4*time.Minute, terminalRun...)
	h.mustStatus("run "+run.ID+" ("+h.describe(run.ID)+")", r.Status, "NEEDS_ATTENTION")
	h.mustTaskStatuses(run.ID, map[string]string{
		"wait_for_catchup": "FAILED", "ai_investigation": "SUCCEEDED", "notify": "SUCCEEDED",
	})
	var reports struct {
		Items []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"items"`
	}
	h.MustDo("GET", "/api/v1/investigations?run_id="+run.ID, nil, &reports, http.StatusOK)
	if len(reports.Items) != 1 || reports.Items[0].Status != "completed" {
		t.Fatalf("reports %+v; want one completed report from the AI service", reports.Items)
	}
	pending := h.approvals(run.ID)
	if len(pending) != 1 || pending[0].ActionType != "retry_task" || pending[0].Status != "PENDING" {
		t.Fatalf("approvals %+v; want one PENDING retry_task", pending)
	}
	var detail struct {
		Proposal struct {
			Params map[string]any `json:"params"`
		} `json:"proposal"`
	}
	h.MustDo("GET", "/api/v1/approvals/"+pending[0].ID, nil, &detail, http.StatusOK)
	if want := h.Task(run.ID, "wait_for_catchup").ID; detail.Proposal.Params["task_id"] != want {
		t.Fatalf("retry_task params %v; want task_id %s (wait_for_catchup)", detail.Proposal.Params, want)
	}

	// Recovery: the processor is back, an operator approves, FlowForge retries the task.
	h.Resume(md.processor)
	paused = false
	var done approval
	h.MustDo("POST", "/api/v1/approvals/"+pending[0].ID+"/approve", map[string]any{"reason": "the processor is back"}, &done, http.StatusOK)
	if done.Status != "EXECUTED" {
		t.Fatalf("approval %+v; want EXECUTED", done)
	}
	r = h.WaitRun(run.ID, 4*time.Minute, "SUCCEEDED", "FAILED", "CANCELLED")
	h.mustStatus("run after approval ("+h.describe(run.ID)+")", r.Status, "SUCCEEDED")
	h.mustTaskStatuses(run.ID, map[string]string{
		"wait_for_catchup": "SUCCEEDED", "quality_check": "SUCCEEDED", "publish_summary": "SUCCEEDED",
	})
	h.AssertHealthy()
}
