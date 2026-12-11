//go:build integration

package approvals_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
)

// fakeAI is the AI service as approvals.AI sees it: it records what was submitted and answers
// Fetch with whatever the test set last.
type fakeAI struct {
	mu        sync.Mutex
	sent      []map[string]any
	fetches   int
	submitErr error
	fetchErr  error
	status    string
	result    json.RawMessage
}

func (f *fakeAI) Submit(_ context.Context, req map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.submitErr != nil {
		return f.submitErr
	}
	f.sent = append(f.sent, req)
	return nil
}

func (f *fakeAI) Fetch(_ context.Context, _ string) (string, json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetches++
	return f.status, f.result, f.fetchErr
}

func (f *fakeAI) set(status, result string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status, f.result = status, json.RawMessage(result)
}

func TestInvestigate_RecordsAPendingReportThatFinishesWhenRead(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	ai := &fakeAI{status: "pending"}
	e.svc.AI = ai

	v, err := e.svc.Investigate(t.Context(), run.ID, "", "key_op", "idem-1")
	if err != nil {
		t.Fatal(err)
	}
	if v.Status != "pending" || v.RunID != run.ID || v.TaskID != "" || v.CompletedAt != nil || !strings.Contains(v.Question, run.ID) {
		t.Fatalf("investigation %+v; want a pending manual one about %s", v, run.ID)
	}
	if len(ai.sent) != 1 || ai.sent[0]["investigation_id"] != v.ID || ai.sent[0]["run_id"] != run.ID || ai.sent[0]["requested_by"] != "key_op" {
		t.Fatalf("sent %v; want one request for %s by key_op", ai.sent, v.ID)
	}

	// The same Idempotency-Key is the same investigation; another key is a new one.
	again, err := e.svc.Investigate(t.Context(), run.ID, "", "key_op", "idem-1")
	if err != nil || again.ID != v.ID {
		t.Fatalf("repeat: %+v, %v; want investigation %s", again, err, v.ID)
	}
	other, err := e.svc.Investigate(t.Context(), run.ID, "why so slow?", "key_op", "idem-2")
	if err != nil || other.ID == v.ID || other.Question != "why so slow?" {
		t.Fatalf("second: %+v, %v; want a new investigation", other, err)
	}

	// While the AI service works, reading shows its status and stores nothing.
	ai.set("running", "null")
	got, err := e.svc.GetInvestigation(t.Context(), v.ID)
	if err != nil || got.Status != "running" || got.CompletedAt != nil {
		t.Fatalf("while running: %+v, %v", got, err)
	}
	// An unreachable AI service leaves the stored row as it is.
	ai.fetchErr = errors.New("connection refused")
	if got, err = e.svc.GetInvestigation(t.Context(), v.ID); err != nil || got.Status != "pending" {
		t.Fatalf("AI down: %+v, %v; want the stored pending row", got, err)
	}
	ai.fetchErr = nil

	// Finished: the first read stores the report and its approval requests, once.
	ai.set("completed", `{"status":"completed","summary":"a failed","proposals":[`+retry(tasks["a"].ID)+`]}`)
	got, err = e.svc.GetInvestigation(t.Context(), v.ID)
	if err != nil || got.Status != "completed" || got.CompletedAt == nil || !strings.Contains(string(got.Result), "a failed") {
		t.Fatalf("finished: %+v, %v", got, err)
	}
	reqs := byInvestigation(t, e, v.ID)
	if len(reqs) != 1 || reqs[0].ActionType != "retry_task" || reqs[0].RunID != run.ID || reqs[0].Status != "PENDING" {
		t.Fatalf("requests %+v; want one PENDING retry_task on %s", reqs, run.ID)
	}
	fetches := ai.fetches
	for range 2 {
		if _, err := e.svc.GetInvestigation(t.Context(), v.ID); err != nil {
			t.Fatal(err)
		}
	}
	if ai.fetches != fetches || len(byInvestigation(t, e, v.ID)) != 1 {
		t.Fatalf("a finished report was fetched again (%d → %d) or its requests duplicated", fetches, ai.fetches)
	}
	if n := e.count(t, `SELECT count(*) FROM workflow_events WHERE event_type = 'approval.requested' AND payload->>'approval_id' = $1`, reqs[0].ID); n != 1 {
		t.Fatalf("%d approval.requested events; want 1", n)
	}

	// Listing never asks the AI service: it shows what is stored.
	ai.set("completed", `{"status":"done?"}`)
	fetches = ai.fetches
	if _, _, err := e.svc.ListInvestigations(t.Context(), run.ID, persistence.Page{}); err != nil || ai.fetches != fetches {
		t.Fatalf("list: %v; it fetched %d times; want 0", err, ai.fetches-fetches)
	}
	// The background finisher stores what nobody read; a report the AI service ended unreadable is
	// stored as failed, with no approval requests.
	if err := e.svc.FinishPending(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, err := e.svc.GetInvestigation(t.Context(), other.ID); err != nil || got.Status != "failed" || got.CompletedAt == nil {
		t.Fatalf("unreadable report %+v, %v; want it stored as failed", got, err)
	}
	if len(byInvestigation(t, e, other.ID)) != 0 {
		t.Fatal("an unreadable report made approval requests")
	}
}

func TestInvestigate_FinishPendingMakesTheRequestsWithoutAReader(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	ai := &fakeAI{status: "pending"}
	e.svc.AI = ai
	v, err := e.svc.Investigate(t.Context(), run.ID, "", "key_op", "k")
	if err != nil {
		t.Fatal(err)
	}
	// A NUL in the report (a quoted log line) is stored, not refused by jsonb.
	ai.set("completed", `{"status":"completed","summary":"line \u0000 here","proposals":[`+retry(tasks["a"].ID)+`]}`)
	if err := e.svc.FinishPending(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reqs := byInvestigation(t, e, v.ID); len(reqs) != 1 || reqs[0].Status != "PENDING" {
		t.Fatalf("requests %+v; want one PENDING request made without anyone reading the report", reqs)
	}
	if got, err := e.svc.GetInvestigation(t.Context(), v.ID); err != nil || got.Status != "completed" {
		t.Fatalf("stored %+v, %v; want completed", got, err)
	}
}

func TestInvestigate_GivesUpOnAnInvestigationTheAIServiceNeverFinishes(t *testing.T) {
	e := newEnv(t)
	run, _ := e.failedRun(t)
	ai := &fakeAI{status: "running"}
	e.svc.AI = ai
	lost, err := e.svc.Investigate(t.Context(), run.ID, "", "key_op", "lost")
	if err != nil {
		t.Fatal(err)
	}
	slow, err := e.svc.Investigate(t.Context(), run.ID, "", "key_op", "slow")
	if err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(29 * time.Minute)
	if got, err := e.svc.GetInvestigation(t.Context(), slow.ID); err != nil || got.Status != "running" {
		t.Fatalf("at 29 min: %+v, %v; want still running", got, err)
	}
	e.clock.Advance(2 * time.Minute)
	if got, err := e.svc.GetInvestigation(t.Context(), slow.ID); err != nil || got.Status != "failed" || !strings.Contains(string(got.Result), "30 minutes") {
		t.Fatalf("at 31 min: %+v, %v; want failed after 30 minutes", got, err)
	}
	ai.fetchErr = errors.New("404: the AI service lost it") // lost: the AI service no longer knows it
	if err := e.svc.FinishPending(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got, err := e.svc.GetInvestigation(t.Context(), lost.ID); err != nil || got.Status != "failed" || got.CompletedAt == nil {
		t.Fatalf("lost: %+v, %v; want failed", got, err)
	}
}

func TestInvestigate_Refusals(t *testing.T) {
	e := newEnv(t)
	run, _ := e.failedRun(t)

	_, err := e.svc.Investigate(t.Context(), run.ID, "", "key_op", "")
	wantCode(t, err, apperrors.CodeUnavailable) // no AI service configured

	ai := &fakeAI{status: "pending"}
	e.svc.AI = ai
	_, err = e.svc.Investigate(t.Context(), "run_missing", "", "key_op", "")
	wantCode(t, err, apperrors.CodeNotFound)
	_, err = e.svc.Investigate(t.Context(), "", "", "key_op", "")
	wantCode(t, err, apperrors.CodeInvalidArgument)
	_, err = e.svc.Investigate(t.Context(), run.ID, strings.Repeat("x", 4001), "key_op", "")
	wantCode(t, err, apperrors.CodeInvalidArgument)
	if len(ai.sent) != 0 {
		t.Fatalf("refused requests reached the AI service: %v", ai.sent)
	}

	ai.submitErr = handlers.NonRetryable("AI_REQUEST_REJECTED", errors.New("POST /ai/v1/investigations: the AI service answered 422"))
	_, err = e.svc.Investigate(t.Context(), run.ID, "", "key_op", "")
	wantCode(t, err, apperrors.CodeInvalidArgument) // a refusal is not worth retrying
	ai.submitErr = errors.New("connection refused")
	_, err = e.svc.Investigate(t.Context(), run.ID, "", "key_op", "")
	wantCode(t, err, apperrors.CodeUnavailable)
	if n := e.count(t, `SELECT count(*) FROM investigations WHERE run_id = $1`, run.ID); n != 0 {
		t.Fatalf("%d investigations recorded after the AI service refused; want 0", n)
	}
}
