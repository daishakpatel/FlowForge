//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/api/service"
	"github.com/daishakpatel/flowforge/internal/approvals"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
)

// exerciseApprovals drives every documented approval and investigation response (06.06). With
// down set, the database is gone and every route answers 503.
func exerciseApprovals(t *testing.T, c *contract, e *apiEnv, down bool) {
	t.Helper()
	op := e.bearer(auth.RoleOperator)
	if down {
		for _, p := range []string{"/api/v1/approvals", "/api/v1/approvals/apr_x", "/api/v1/investigations", "/api/v1/investigations/inv_x"} {
			want(t, c.do(t, e.raw, "GET", p, nil, op...).Code, 503, p+" with the database gone")
		}
		for _, p := range []string{"/api/v1/approvals/apr_x/approve", "/api/v1/approvals/apr_x/reject"} {
			want(t, c.do(t, e.raw, "POST", p, []byte(`{"reason":"r"}`), op...).Code, 503, p+" with the database gone")
		}
		want(t, c.do(t, e.raw, "POST", "/api/v1/investigations", []byte(`{"run_id":"run_x"}`), op...).Code, 503, "investigate with the database gone")
		return
	}

	runID, inv := seedInvestigation(t, e)
	rec := c.do(t, e.raw, "GET", "/api/v1/approvals?run_id="+runID, nil, op...)
	want(t, rec.Code, 200, "list approvals")
	list := decodeBody[listResponse[approvalResponse]](t, rec.Body.Bytes())
	if len(list.Items) != 2 {
		t.Fatalf("approvals of the run = %s, want 2", rec.Body.Bytes())
	}
	var retry, check approvalResponse // newest first, so find them by type
	for _, a := range list.Items {
		if a.ActionType == "retry_task" {
			retry = a
		} else {
			check = a
		}
	}
	if retry.ActionType != "retry_task" || check.ActionType != "manual_check" || retry.Status != "PENDING" {
		t.Fatalf("approvals = %+v, %+v", retry, check)
	}
	want(t, c.do(t, e.raw, "GET", "/api/v1/approvals?status=bogus", nil, op...).Code, 400, "unknown status")
	want(t, c.do(t, e.raw, "GET", "/api/v1/approvals/"+retry.ID, nil, op...).Code, 200, "get approval")
	want(t, c.do(t, e.raw, "GET", "/api/v1/approvals/apr_missing", nil, op...).Code, 404, "missing approval")
	want(t, c.do(t, e.raw, "GET", "/api/v1/investigations?run_id="+runID, nil, op...).Code, 200, "list investigations")
	want(t, c.do(t, e.raw, "GET", "/api/v1/investigations?cursor=garbage!", nil, op...).Code, 400, "bad cursor")
	want(t, c.do(t, e.raw, "GET", "/api/v1/investigations/"+inv, nil, op...).Code, 200, "get investigation")
	want(t, c.do(t, e.raw, "GET", "/api/v1/investigations/inv_missing", nil, op...).Code, 404, "missing investigation")

	// The operator proxy (07.03): 202 with a pending investigation; a viewer cannot ask.
	rec = c.do(t, e.raw, "POST", "/api/v1/investigations", []byte(`{"run_id":"`+runID+`","question":"why?"}`), op...)
	want(t, rec.Code, 202, "investigate")
	if v := decodeBody[investigationResponse](t, rec.Body.Bytes()); v.Status != "pending" || v.TaskID != nil || rec.Header().Get("Location") != "/api/v1/investigations/"+v.ID {
		t.Errorf("investigate = %s (Location %q); want a pending manual investigation", rec.Body.Bytes(), rec.Header().Get("Location"))
	}
	want(t, c.do(t, e.raw, "POST", "/api/v1/investigations", []byte(`{"run_id":"`+runID+`"}`), e.bearer(auth.RoleViewer)...).Code, 403, "viewer investigates")
	want(t, c.do(t, e.raw, "POST", "/api/v1/investigations", []byte(`{}`), op...).Code, 400, "investigate without run_id")
	want(t, c.do(t, e.raw, "POST", "/api/v1/investigations", []byte(`{"run_id":"run_missing"}`), op...).Code, 404, "investigate a missing run")

	// Decisions: a viewer cannot decide; bad bodies are 400; the retry executes; the check is rejected.
	approve, reject := "/api/v1/approvals/"+retry.ID+"/approve", "/api/v1/approvals/"+check.ID+"/reject"
	want(t, c.do(t, e.raw, "POST", approve, nil, e.bearer(auth.RoleViewer)...).Code, 403, "viewer approves")
	want(t, c.do(t, e.raw, "POST", approve, []byte(`{"surprise":1}`), op...).Code, 400, "unknown field")
	want(t, c.do(t, e.raw, "POST", "/api/v1/approvals/apr_missing/approve", nil, op...).Code, 404, "approve missing")
	rec = c.do(t, e.raw, "POST", approve, []byte(`{"reason":"safe"}`), op...)
	want(t, rec.Code, 200, "approve")
	if a := decodeBody[approvalResponse](t, rec.Body.Bytes()); a.Status != "EXECUTED" {
		t.Errorf("approved retry_task = %s, want EXECUTED", rec.Body.Bytes())
	}
	want(t, c.do(t, e.raw, "POST", reject, []byte(`{}`), op...).Code, 400, "reject without a reason")
	want(t, c.do(t, e.raw, "POST", "/api/v1/approvals/apr_missing/reject", []byte(`{"reason":"no"}`), op...).Code, 404, "reject missing")
	want(t, c.do(t, e.raw, "POST", reject, []byte(`{"reason":"not needed"}`), op...).Code, 200, "reject")
	want(t, c.do(t, e.raw, "POST", "/api/v1/approvals/"+check.ID+"/approve", nil, op...).Code, 409, "approve a rejected request")
	want(t, c.do(t, e.raw, "POST", "/api/v1/approvals/"+retry.ID+"/reject", []byte(`{"reason":"late"}`), op...).Code, 409, "reject an executed request")
}

// seedInvestigation makes a run that failed at a, then stores an AI report on it with a
// retry_task and a manual_check proposal through the worker API's result hook.
func seedInvestigation(t *testing.T, e *apiEnv) (runID, investigationID string) {
	t.Helper()
	ctx := t.Context()
	def, err := e.runs.DefRepo.Create(ctx, e.pool, persistence.NewDefinition{
		Name: "approvals", Version: 1, CreatedBy: "t",
		Definition: []byte(`{"name":"approvals","version":1,"tasks":[{"id":"a","type":"noop"},{"id":"b","type":"noop","depends_on":["a"]}]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := e.runs.Start(ctx, service.StartRunParams{DefinitionID: def.ID, Actor: "t"})
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		`UPDATE workflow_tasks SET status = CASE task_key WHEN 'a' THEN 'FAILED' ELSE 'SKIPPED' END WHERE run_id = $1`,
		`UPDATE workflow_runs SET status = 'FAILED' WHERE id = $1`,
	} {
		if _, err := e.pool.Exec(ctx, sql, run.ID); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := e.runs.Tasks(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	var failed persistence.TaskView
	for _, r := range service.Heads(rows) {
		if r.Key == "a" {
			failed = r
		}
	}
	ai := failed // the report is filed against task a; only its type matters to the hook
	ai.Type = model.TaskTypeAIInvestigation
	investigationID = "0123456789abcdef0123456789abcdef"
	result := `{"investigation_id":"` + investigationID + `","question":"why?","status":"completed","summary":"a failed",` +
		`"report":{"status":"completed","summary":"a failed","proposals":[` +
		`{"action_type":"retry_task","params":{"task_id":"` + failed.ID + `"},"risk":"low","rationale":"transient"},` +
		`{"action_type":"manual_check","params":{},"risk":"low","rationale":"look"}]}}`
	err = e.runs.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		_, err := e.deps.Approvals.(*approvals.Service).TaskResult(ctx, tx, ai, json.RawMessage(result))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return run.ID, investigationID
}

// fakeAI is an AI service that accepts every investigation and never finishes one.
type fakeAI struct{}

func (fakeAI) Submit(context.Context, map[string]any) error { return nil }

func (fakeAI) Fetch(context.Context, string) (string, json.RawMessage, error) {
	return "running", nil, nil
}
