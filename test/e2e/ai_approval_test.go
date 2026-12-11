//go:build e2e

package e2e

import (
	"net/http"
	"testing"
	"time"
)

type approval struct {
	ID              string         `json:"id"`
	RunID           string         `json:"run_id"`
	InvestigationID string         `json:"investigation_id"`
	ActionType      string         `json:"action_type"`
	Status          string         `json:"status"`
	DecidedBy       *string        `json:"decided_by"`
	ExecutionResult map[string]any `json:"execution_result"`
}

func (h *Harness) approvals(runID string) []approval {
	h.t.Helper()
	var l struct {
		Items []approval `json:"items"`
	}
	h.MustDo("GET", "/api/v1/approvals?run_id="+runID, nil, &l, http.StatusOK)
	return l.Items
}

func (h *Harness) apiKey(name, role string) string {
	h.t.Helper()
	var k struct {
		Key string `json:"key"`
	}
	h.MustDo("POST", "/api/v1/api-keys", map[string]any{"name": name, "role": role}, &k, http.StatusCreated)
	return k.Key
}

// TestAIApproval_ProposalToRemediation (06.06): a task fails, the AI investigation proposes a
// retry_task, the run waits in NEEDS_ATTENTION with a PENDING approval, a viewer and the AI's own
// key cannot approve it, an operator approves it, FlowForge reruns the task and the run succeeds.
// The approval's whole history is in the run's events.
func TestAIApproval_ProposalToRemediation(t *testing.T) {
	h := New(t)
	ai := h.startFakeAI(t)
	h.StartAPI()
	h.StartScheduler()
	w1 := h.StartWorker("worker-1", 1)
	r := h.StartRun(h.CreateWorkflow(fixture("ai-approval")), nil)
	ai.propose(map[string]any{
		"action_type": "retry_task", "params": map[string]any{"task_id": h.Task(r.ID, "work").ID},
		"risk": "low", "rationale": "the worker died mid-task", "requires_approval": true,
	})
	h.WaitAttempt(r.ID, "work", 30*time.Second, running("worker-1"))
	h.Kill(w1) // the only attempt is lost: work FAILED, so investigate runs
	h.StartWorker("worker-2", 1)

	h.mustStatus("run", h.WaitRun(r.ID, runTimeout, terminalRun...).Status, "NEEDS_ATTENTION")
	h.mustTaskStatuses(r.ID, map[string]string{"work": "FAILED", "investigate": "SUCCEEDED", "publish": "SKIPPED"})
	pending := h.approvals(r.ID)
	if len(pending) != 1 || pending[0].Status != "PENDING" || pending[0].ActionType != "retry_task" {
		t.Fatalf("approvals %+v; want one PENDING retry_task", pending)
	}
	var reports struct {
		Items []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"items"`
	}
	h.MustDo("GET", "/api/v1/investigations?run_id="+r.ID, nil, &reports, http.StatusOK)
	if len(reports.Items) != 1 || reports.Items[0].ID != pending[0].InvestigationID || reports.Items[0].Status != "completed" {
		t.Errorf("reports %+v; want the one the approval came from", reports.Items)
	}

	// Neither a viewer nor the AI service's own key (ai-readonly never writes) can decide.
	approve := "/api/v1/approvals/" + pending[0].ID + "/approve"
	for _, role := range []string{"viewer", "ai-readonly"} {
		key := h.apiKey("e2e-"+role, role)
		if status, body, _ := h.Do("POST", approve, nil, nil, "Authorization", "Bearer "+key); status != http.StatusForbidden {
			t.Errorf("%s approve: %d %s; want 403", role, status, body)
		}
	}
	if a := h.approvals(r.ID)[0]; a.Status != "PENDING" {
		t.Fatalf("approval %s after refused decisions; want PENDING", a.Status)
	}

	var done approval
	h.MustDo("POST", approve, map[string]any{"reason": "the worker crashed; a retry is safe"}, &done, http.StatusOK)
	if done.Status != "EXECUTED" || done.DecidedBy == nil {
		t.Fatalf("approval %+v; want EXECUTED with decided_by", done)
	}
	h.mustStatus("run after approval", h.WaitRun(r.ID, runTimeout, "SUCCEEDED", "FAILED", "CANCELLED").Status, "SUCCEEDED")
	h.mustTaskStatuses(r.ID, map[string]string{"work": "SUCCEEDED", "investigate": "SKIPPED", "publish": "SUCCEEDED"})

	// Approving again changes nothing.
	var again approval
	h.MustDo("POST", approve, nil, &again, http.StatusOK)
	if again.Status != "EXECUTED" || len(h.Tasks(r.ID, true)) != 6 {
		t.Errorf("second approve: %s, %d task rows; want EXECUTED and 6 rows (3 + work, investigate and publish rerun)", again.Status, len(h.Tasks(r.ID, true)))
	}

	// The audit trail: the run's events record the request, the decision and the execution.
	var evs struct {
		Items []struct {
			Type string `json:"event_type"`
		} `json:"items"`
	}
	h.MustDo("GET", "/api/v1/runs/"+r.ID+"/events?limit=200", nil, &evs, http.StatusOK)
	seen := map[string]int{}
	for _, e := range evs.Items {
		seen[e.Type]++
	}
	for _, typ := range []string{"approval.requested", "approval.decided", "approval.executed"} {
		if seen[typ] != 1 {
			t.Errorf("%d %s events; want 1 (%v)", seen[typ], typ, seen)
		}
	}
	h.AssertHealthy()
}
