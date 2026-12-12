//go:build integration

package approvals_test

import (
	"context"
	crand "crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/daishakpatel/flowforge/internal/api/service"
	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/approvals"
	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/events"
	"github.com/daishakpatel/flowforge/internal/ids"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
)

var t0 = time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)

// env is a migrated database, the production wiring of approvals.Service and a fake clock.
type env struct {
	pool  *pgxpool.Pool
	tm    *pg.TxManager
	defs  *pg.DefinitionRepo
	runs  *service.RunService
	svc   *approvals.Service
	clock *clock.Fake
}

func newEnv(t *testing.T) *env {
	t.Helper()
	db := testutil.NewFlowforgeDB(t)
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	gen := ids.NewGenerator(clock.Real{}, crand.Reader)
	rec := events.NewRecorder(clock.Real{}, gen, "test")
	tm := pg.NewTxManager(pool, clock.Real{}, nil)
	defs, runRepo := pg.NewDefinitionRepo(gen), pg.NewRunRepo(gen, rec)
	runs := &service.RunService{
		DB: pool, Tx: tm, DefRepo: defs, RunRepo: runRepo, Reruns: runRepo, TaskRepo: pg.NewTaskRepo(rec),
		AttemptRepo: pg.NewAttemptRepo(gen, rec), EventRepo: pg.EventRepo{}, RunControl: pg.RunControlRepo{},
		Notify: pg.SchedulerRepo{}, Clock: clock.Real{},
	}
	fc := clock.NewFake(t0)
	svc := &approvals.Service{
		DB: pool, Tx: tm, Repo: pg.NewApprovalRepo(gen), Events: rec, Clock: fc,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Exec:   &approvals.Executor{Runs: approvals.RunControl{Svc: runs, Defs: defs, DB: pool}, Clock: fc},
	}
	return &env{pool: pool, tm: tm, defs: defs, runs: runs, svc: svc, clock: fc}
}

// failedRun starts a run of a→b and records it as failed at a (b SKIPPED), as the scheduler would.
func (e *env) failedRun(t *testing.T) (persistence.RunView, map[string]persistence.TaskView) {
	t.Helper()
	def, err := e.defs.Create(t.Context(), e.pool, persistence.NewDefinition{
		Name: "wf", Version: 1, CreatedBy: "t",
		Definition: []byte(`{"name":"wf","version":1,"tasks":[{"id":"a","type":"noop"},{"id":"b","type":"noop","depends_on":["a"]}]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := e.runs.Start(t.Context(), service.StartRunParams{DefinitionID: def.ID, Actor: "t"})
	if err != nil {
		t.Fatal(err)
	}
	e.exec(t, `UPDATE workflow_tasks SET status = CASE task_key WHEN 'a' THEN 'FAILED' ELSE 'SKIPPED' END WHERE run_id = $1`, run.ID)
	e.exec(t, `UPDATE workflow_runs SET status = 'FAILED' WHERE id = $1`, run.ID)
	return run, e.tasks(t, run.ID)
}

func (e *env) tasks(t *testing.T, runID string) map[string]persistence.TaskView {
	t.Helper()
	rows, err := e.runs.Tasks(t.Context(), runID)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]persistence.TaskView{}
	for _, r := range service.Heads(rows) {
		out[r.Key] = r
	}
	return out
}

func (e *env) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := e.pool.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func (e *env) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// store runs the result hook as the worker API does, in its own transaction.
func (e *env) store(t *testing.T, task persistence.TaskView, result string) json.RawMessage {
	t.Helper()
	var out json.RawMessage
	err := e.tm.WithTx(t.Context(), pgx.TxOptions{}, func(tx pgx.Tx) error {
		var err error
		out, err = e.svc.TaskResult(t.Context(), tx, task, json.RawMessage(result))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// report is an AI_INVESTIGATION task result with the given proposals.
func report(id string, proposals ...string) string {
	return `{"investigation_id":"` + id + `","question":"why?","status":"completed","summary":"a failed","report_ref":"/api/v1/investigations/` + id +
		`","report":{"status":"completed","summary":"a failed","proposals":[` + strings.Join(proposals, ",") + `]}}`
}

func retry(taskID string) string {
	return `{"action_type":"retry_task","params":{"task_id":"` + taskID + `"},"risk":"low","rationale":"transient","requires_approval":true}`
}

const manual = `{"action_type":"manual_check","params":{"what":"disk"},"risk":"low","rationale":"r","requires_approval":true}`

func aiTask(id, runID string) persistence.TaskView {
	return persistence.TaskView{ID: id, RunID: runID, Key: "investigate", Type: model.TaskTypeAIInvestigation}
}

func byInvestigation(t *testing.T, e *env, investigationID string) []persistence.ApprovalView {
	t.Helper()
	rows, _, err := e.svc.ListApprovals(t.Context(), persistence.ApprovalFilter{InvestigationID: investigationID}, persistence.Page{})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func wantCode(t *testing.T, err error, code apperrors.Code) {
	t.Helper()
	if apperrors.CodeOf(err) != code {
		t.Fatalf("error %v; want %s", err, code)
	}
}

func TestTaskResult_StoresTheReportAndOneRequestPerExecutableProposal(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	scale := `{"action_type":"scale_workers","params":{"n":9},"risk":"high","rationale":"r","requires_approval":true}`
	badRisk := `{"action_type":"none","params":{},"risk":"catastrophic","rationale":"r","requires_approval":true}`
	in := report("inv1", retry(tasks["a"].ID), scale, manual, badRisk)

	out := e.store(t, aiTask("task_ai", run.ID), in)
	var slim struct {
		ApprovalIDs []string `json:"approval_ids"`
		Skipped     []struct {
			ActionType string `json:"action_type"`
		} `json:"skipped_proposals"`
		Report json.RawMessage `json:"report"`
	}
	if err := json.Unmarshal(out, &slim); err != nil {
		t.Fatal(err)
	}
	if len(slim.ApprovalIDs) != 2 || len(slim.Skipped) != 2 || slim.Skipped[0].ActionType != "scale_workers" || slim.Report != nil {
		t.Fatalf("task result %s; want 2 approvals, scale_workers and the bad risk skipped, no report", out)
	}
	inv, err := e.svc.GetInvestigation(t.Context(), "inv1")
	if err != nil || inv.RunID != run.ID || inv.TaskID != "task_ai" || inv.Status != "completed" || !strings.Contains(string(inv.Result), "retry_task") {
		t.Fatalf("investigation %+v, %v", inv, err)
	}
	rows := byInvestigation(t, e, "inv1")
	if len(rows) != 2 || rows[0].Status != approvals.StatusPending || !rows[0].ExpiresAt.Equal(t0.Add(approvals.DefaultTTL)) || rows[0].RequestedBy != "ai" {
		t.Fatalf("approvals %+v", rows)
	}

	// The same result again (a redelivered completion): nothing new, the same ids.
	var again struct {
		ApprovalIDs []string `json:"approval_ids"`
	}
	_ = json.Unmarshal(e.store(t, aiTask("task_ai", run.ID), in), &again)
	if strings.Join(again.ApprovalIDs, ",") != strings.Join(slim.ApprovalIDs, ",") {
		t.Errorf("ids %v then %v; want the same", slim.ApprovalIDs, again.ApprovalIDs)
	}
	if n := e.count(t, `SELECT count(*) FROM approval_requests`); n != 2 {
		t.Errorf("%d approval rows; want 2", n)
	}
	if n := e.count(t, `SELECT count(*) FROM workflow_events WHERE event_type = 'approval.requested' AND run_id = $1`, run.ID); n != 2 {
		t.Errorf("%d approval.requested events; want 2", n)
	}
}

func TestTaskResult_OtherTasksAndBadReports(t *testing.T) {
	e := newEnv(t)
	run, _ := e.failedRun(t)
	plain := persistence.TaskView{ID: "task_x", RunID: run.ID, Type: "noop"}
	if out := e.store(t, plain, `{"anything":1}`); string(out) != `{"anything":1}` {
		t.Errorf("a noop result became %s", out)
	}
	for _, bad := range []string{`{"status":"completed"}`, `{"investigation_id":"inv2","report":{"status":"maybe"}}`, `[1,2]`} {
		if out := e.store(t, aiTask("task_ai", run.ID), bad); !strings.Contains(string(out), "report_error") || strings.Contains(string(out), "report_ref") {
			t.Errorf("%s: result %s; want report_error and no report_ref (nothing is stored at it)", bad, out)
		}
	}
	if n := e.count(t, `SELECT count(*) FROM investigations`); n != 0 {
		t.Errorf("%d investigations stored from bad reports", n)
	}
}

func TestApprove_RetryTaskReruns_ThenIsIdempotent(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", retry(tasks["a"].ID)))
	id := byInvestigation(t, e, "inv1")[0].ID

	a, err := e.svc.Approve(t.Context(), id, "key_op", "looks right")
	if err != nil {
		t.Fatal(err)
	}
	if a.Status != approvals.StatusExecuted || a.DecidedBy != "key_op" || a.DecisionReason != "looks right" || !strings.Contains(string(a.ExecutionResult), "rerun_task_ids") {
		t.Fatalf("approval %+v (%s)", a, a.ExecutionResult)
	}
	if n := e.count(t, `SELECT count(*) FROM workflow_tasks WHERE run_id = $1 AND task_key = 'a'`, run.ID); n != 2 {
		t.Errorf("%d rows for task a; want the original and its rerun", n)
	}
	if r, _ := e.runs.Get(t.Context(), run.ID); r.Status != model.RunRunning {
		t.Errorf("run %s; want RUNNING after the rerun", r.Status)
	}

	// A double approve returns the record and executes nothing.
	again, err := e.svc.Approve(t.Context(), id, "key_op2", "")
	if err != nil || again.Status != approvals.StatusExecuted || again.DecidedBy != "key_op" {
		t.Fatalf("second approve %+v, %v", again, err)
	}
	if n := e.count(t, `SELECT count(*) FROM workflow_tasks WHERE run_id = $1 AND task_key = 'a'`, run.ID); n != 2 {
		t.Errorf("%d rows for task a after a double approve; want 2", n)
	}
	_, err = e.svc.Reject(t.Context(), id, "key_op", "too late")
	wantCode(t, err, apperrors.CodeInvalidState)
	for typ, want := range map[string]int{"approval.requested": 1, "approval.decided": 1, "approval.executed": 1} {
		if n := e.count(t, `SELECT count(*) FROM workflow_events WHERE event_type = $1`, typ); n != want {
			t.Errorf("%d %s events; want %d", n, typ, want)
		}
	}
}

// flakyRuns fails the first fails reruns with a transient error, as a database blip would.
type flakyRuns struct {
	approvals.Runs
	fails int
}

func (f *flakyRuns) Rerun(ctx context.Context, p service.RerunParams) ([]string, error) {
	if f.fails > 0 {
		f.fails--
		return nil, apperrors.Unavailable("database blip", 0, nil)
	}
	return f.Runs.Rerun(ctx, p)
}

// An execution cut short by a transient error leaves the request APPROVED, not FAILED; approving
// it again once no execution can still be running executes it (as after a crash mid-execution).
func TestApprove_InterruptedExecutionIsFinishedByALaterApprove(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", retry(tasks["a"].ID)))
	id := byInvestigation(t, e, "inv1")[0].ID
	e.svc.Exec = &approvals.Executor{Runs: &flakyRuns{Runs: e.svc.Exec.Runs, fails: 1}, Clock: e.clock}

	_, err := e.svc.Approve(t.Context(), id, "key_op", "looks right")
	wantCode(t, err, apperrors.CodeUnavailable)
	a, err := e.svc.Approve(t.Context(), id, "key_op2", "") // the first could still be executing
	if err != nil || a.Status != approvals.StatusApproved {
		t.Fatalf("approve within the execution window: %+v, %v; want it APPROVED and untouched", a, err)
	}
	e.clock.Advance(2 * time.Minute)
	a, err = e.svc.Approve(t.Context(), id, "key_op2", "")
	if err != nil || a.Status != approvals.StatusExecuted || a.DecidedBy != "key_op" {
		t.Fatalf("approve after the window: %+v, %v; want EXECUTED, decided by key_op", a, err)
	}
	if n := e.count(t, `SELECT count(*) FROM workflow_tasks WHERE run_id = $1 AND task_key = 'a'`, run.ID); n != 2 {
		t.Errorf("%d rows for task a; want the original and one rerun", n)
	}
	for typ, want := range map[string]int{"approval.decided": 1, "approval.executed": 1} {
		if n := e.count(t, `SELECT count(*) FROM workflow_events WHERE event_type = $1`, typ); n != want {
			t.Errorf("%d %s events; want %d", n, typ, want)
		}
	}
}

// A proposal that has gone stale (its run was remediated already) fails without changing anything.
func TestApprove_StaleRetryTaskFailsWithoutMutation(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", retry(tasks["a"].ID)))
	e.store(t, aiTask("task_ai2", run.ID), report("inv2", retry(tasks["a"].ID)))
	if _, err := e.svc.Approve(t.Context(), byInvestigation(t, e, "inv1")[0].ID, "key_op", ""); err != nil {
		t.Fatal(err)
	}
	before := e.count(t, `SELECT count(*) FROM workflow_tasks WHERE run_id = $1`, run.ID)

	a, err := e.svc.Approve(t.Context(), byInvestigation(t, e, "inv2")[0].ID, "key_op", "")
	if err != nil {
		t.Fatal(err)
	}
	if a.Status != approvals.StatusFailed || !strings.Contains(string(a.ExecutionResult), "RUNNING") {
		t.Errorf("stale approval %s (%s); want FAILED saying the run is RUNNING", a.Status, a.ExecutionResult)
	}
	if after := e.count(t, `SELECT count(*) FROM workflow_tasks WHERE run_id = $1`, run.ID); after != before {
		t.Errorf("tasks %d → %d; a stale proposal changed the run", before, after)
	}
}

func TestApprove_UnknownActionNeverExecutes(t *testing.T) {
	e := newEnv(t)
	run, _ := e.failedRun(t)
	// cancel_run is in the table's CHECK (00E §2) but not on the executor's allow-list.
	a, created, err := pg.NewApprovalRepo(ids.NewGenerator(clock.Real{}, crand.Reader)).InsertApproval(t.Context(), e.pool, persistence.NewApproval{
		RunID: run.ID, InvestigationID: "inv9", ActionType: "cancel_run", Proposal: json.RawMessage(`{"action_type":"cancel_run","params":{}}`),
		Risk: "high", ExpiresAt: t0.Add(time.Hour), RequestedBy: "ai",
	})
	if err != nil || !created {
		t.Fatal(created, err)
	}
	got, err := e.svc.Approve(t.Context(), a.ID, "key_op", "")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != approvals.StatusFailed || !strings.Contains(string(got.ExecutionResult), "allow-list") {
		t.Errorf("approval %s (%s); want FAILED, not on the allow-list", got.Status, got.ExecutionResult)
	}
	if r, _ := e.runs.Get(t.Context(), run.ID); r.Status != model.RunFailed || r.CancelRequested {
		t.Errorf("run %s (cancel requested %v); want it untouched", r.Status, r.CancelRequested)
	}
}

func TestReject_NeedsAReasonAndIsFinal(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", retry(tasks["a"].ID)))
	id := byInvestigation(t, e, "inv1")[0].ID

	_, err := e.svc.Reject(t.Context(), id, "key_op", "  ")
	wantCode(t, err, apperrors.CodeInvalidArgument)
	_, err = e.svc.Reject(t.Context(), id, "key_op", strings.Repeat("x", approvals.MaxReasonRunes+1))
	wantCode(t, err, apperrors.CodeInvalidArgument)

	a, err := e.svc.Reject(t.Context(), id, "key_op", "not now")
	if err != nil || a.Status != approvals.StatusRejected || a.DecisionReason != "not now" {
		t.Fatalf("reject %+v, %v", a, err)
	}
	if again, err := e.svc.Reject(t.Context(), id, "key_op", "again"); err != nil || again.DecisionReason != "not now" {
		t.Errorf("repeat reject %+v, %v; want the first decision unchanged", again, err)
	}
	_, err = e.svc.Approve(t.Context(), id, "key_op", "")
	wantCode(t, err, apperrors.CodeInvalidState)
	if n := e.count(t, `SELECT count(*) FROM workflow_tasks WHERE run_id = $1`, run.ID); n != 2 {
		t.Errorf("%d task rows; a rejected proposal must change nothing", n)
	}
	_, err = e.svc.Approve(t.Context(), "apr_missing", "key_op", "")
	wantCode(t, err, apperrors.CodeNotFound)
}

func TestExpiry_PendingRequestsExpireAndCannotBeApproved(t *testing.T) {
	e := newEnv(t)
	run, tasks := e.failedRun(t)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", retry(tasks["a"].ID), manual))
	e.clock.Advance(approvals.DefaultTTL + time.Minute)

	rows := byInvestigation(t, e, "inv1")
	for _, a := range rows {
		if a.Status != approvals.StatusExpired || a.DecidedAt == nil {
			t.Errorf("approval %s %s; want EXPIRED with decided_at", a.ID, a.Status)
		}
	}
	_, err := e.svc.Approve(t.Context(), rows[0].ID, "key_op", "")
	wantCode(t, err, apperrors.CodeInvalidState)
	if n := e.count(t, `SELECT count(*) FROM workflow_events WHERE event_type = 'approval.decided' AND payload->>'status' = 'EXPIRED'`); n != 2 {
		t.Errorf("%d approval.decided EXPIRED events; want 2", n)
	}
}

// TestDecisions_AreCountedOnceByStatus (08.02): flowforge_approvals_total{status} counts each
// committed decision, execution and expiry once; repeats count nothing.
func TestDecisions_AreCountedOnceByStatus(t *testing.T) {
	e := newEnv(t)
	m, err := approvals.NewDecisions(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	e.svc.Decisions = m
	run, tasks := e.failedRun(t)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", retry(tasks["a"].ID), manual))
	rows := byInvestigation(t, e, "inv1")
	for range 2 {
		if _, err := e.svc.Approve(t.Context(), rows[0].ID, "key_op", ""); err != nil {
			t.Fatal(err)
		}
		if _, err := e.svc.Reject(t.Context(), rows[1].ID, "key_op", "not now"); err != nil {
			t.Fatal(err)
		}
	}
	e.store(t, aiTask("task_ai2", run.ID), report("inv2", manual))
	e.clock.Advance(approvals.DefaultTTL + time.Minute)
	byInvestigation(t, e, "inv2") // a read expires it
	for status, want := range map[string]float64{
		approvals.StatusApproved: 1, approvals.StatusExecuted: 1, approvals.StatusRejected: 1, approvals.StatusExpired: 1,
	} {
		if got := promtest.ToFloat64(m.WithLabelValues(status)); got != want {
			t.Errorf("%s counted %v, want %v", status, got, want)
		}
	}
}

// TestBacklog_PendingCountAndOldestAge (08.03, ApprovalsPendingTooLong): the gauges show the
// undecided, unexpired requests and how long the oldest has waited; decided and expired ones
// (even before a read sweeps them) drop out.
func TestBacklog_PendingCountAndOldestAge(t *testing.T) {
	e := newEnv(t)
	b, err := approvals.NewBacklog(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	observe := func(wantN, wantAge float64) {
		t.Helper()
		if err := e.svc.ObserveBacklog(t.Context(), b); err != nil {
			t.Fatal(err)
		}
		// The age is on the database's clock: allow the seconds this test itself takes.
		if n, age := promtest.ToFloat64(b.Pending), promtest.ToFloat64(b.OldestAge); n != wantN || age < wantAge || age > wantAge+30 {
			t.Errorf("pending %v, oldest age %v s; want %v, %v", n, age, wantN, wantAge)
		}
	}
	observe(0, 0)
	run, tasks := e.failedRun(t)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", retry(tasks["a"].ID), manual))
	// The requests were made 10 minutes ago, and the TTL has since changed: the age is still
	// 10 minutes (it is not worked back from today's TTL).
	if _, err := e.pool.Exec(t.Context(), `UPDATE approval_requests SET requested_at = requested_at - interval '10 minutes'`); err != nil {
		t.Fatal(err)
	}
	e.svc.TTL = 48 * time.Hour
	e.clock.Advance(10 * time.Minute)
	observe(2, 600)
	e.svc.TTL = 0
	rows := byInvestigation(t, e, "inv1")
	if _, err := e.svc.Reject(t.Context(), rows[0].ID, "key_op", "not now"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.Reject(t.Context(), rows[1].ID, "key_op", "not now"); err != nil {
		t.Fatal(err)
	}
	observe(0, 0)
	e.store(t, aiTask("task_ai2", run.ID), report("inv2", manual))
	e.clock.Advance(approvals.DefaultTTL + time.Minute) // past expiry, not yet swept
	observe(0, 0)
}

func TestApprove_ReplayRange(t *testing.T) {
	e := newEnv(t)
	run, _ := e.failedRun(t)
	replay := func(from, to time.Time) string {
		return `{"action_type":"replay_range","params":{"from":"` + from.Format(time.RFC3339) + `","to":"` + to.Format(time.RFC3339) +
			`"},"risk":"medium","rationale":"r","requires_approval":true}`
	}
	from, to := t0.Add(-3*time.Hour), t0.Add(-2*time.Hour)
	e.store(t, aiTask("task_ai", run.ID), report("inv1", replay(from, to), replay(t0.Add(-30*24*time.Hour), t0)))
	rows := byInvestigation(t, e, "inv1")
	byIndex := map[int]persistence.ApprovalView{}
	for _, r := range rows {
		byIndex[r.ProposalIndex] = r
	}

	// Before market-data-replay is registered, an approval fails and says how to register it.
	a, err := e.svc.Approve(t.Context(), byIndex[0].ID, "key_op", "")
	if err != nil || a.Status != approvals.StatusFailed || !strings.Contains(string(a.ExecutionResult), "market-data-replay") {
		t.Fatalf("approval %+v (%s), %v", a, a.ExecutionResult, err)
	}
	// 30 days is over the cap whatever is registered.
	a, err = e.svc.Approve(t.Context(), byIndex[1].ID, "key_op", "")
	if err != nil || a.Status != approvals.StatusFailed || !strings.Contains(string(a.ExecutionResult), "at most") {
		t.Fatalf("wide approval %+v (%s), %v", a, a.ExecutionResult, err)
	}

	// Registered, a fresh proposal starts a replay run whose input is the range.
	if _, err := e.defs.Create(t.Context(), e.pool, persistence.NewDefinition{
		Name: approvals.ReplayWorkflow, Version: 1, CreatedBy: "t",
		Definition: []byte(`{"name":"market-data-replay","version":1,"tasks":[{"id":"replay","type":"REPLAY_RANGE"}]}`),
	}); err != nil {
		t.Fatal(err)
	}
	e.store(t, aiTask("task_ai2", run.ID), report("inv2", replay(from, to)))
	a, err = e.svc.Approve(t.Context(), byInvestigation(t, e, "inv2")[0].ID, "key_op", "")
	if err != nil || a.Status != approvals.StatusExecuted {
		t.Fatalf("approval %+v (%s), %v", a, a.ExecutionResult, err)
	}
	var res struct {
		RunID string `json:"run_id"`
	}
	_ = json.Unmarshal(a.ExecutionResult, &res)
	started, err := e.runs.Get(t.Context(), res.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var input map[string]any
	_ = json.Unmarshal(started.Input, &input)
	if input["mode"] != "time_range" || input["from_time"] != from.Format(time.RFC3339) || input["symbols"] == nil {
		t.Errorf("replay run input %s", started.Input)
	}
}
