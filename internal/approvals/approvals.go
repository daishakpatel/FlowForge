// Package approvals closes the AI loop inside FlowForge (task 06.06, ADR-015/ADR-018: the AI
// proposes, FlowForge decides and executes; docs/architecture/ai-approvals.md).
//
//   - Reports: when an AI_INVESTIGATION task succeeds, TaskResult stores its report in
//     investigations and makes one approval request per proposal the executor may run, in the
//     transaction that completes the task (workerapi.ResultHook). Idempotent: the report is kept
//     once per investigation id and a proposal's request once per (investigation, index).
//   - Decisions: operators approve or reject a PENDING request (conditional updates, ADR-020);
//     a request not decided within its TTL (24 h) becomes EXPIRED.
//   - Execution: only the approval that moved a request to APPROVED runs it, through Executor,
//     which checks the action against its allow-list and the run's current state first. The
//     outcome is recorded (EXECUTED or FAILED) and never retried automatically.
//
// State machine: PENDING → APPROVED → EXECUTED | FAILED; PENDING → REJECTED | EXPIRED. Events:
// approval.requested, approval.decided (APPROVED, REJECTED or EXPIRED), approval.executed
// (EXECUTED or FAILED).
package approvals

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/events"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/workflow/statemachine"
)

// Approval statuses (00E §2 approval_requests).
const (
	StatusPending  = "PENDING"
	StatusApproved = "APPROVED"
	StatusRejected = "REJECTED"
	StatusExecuted = "EXECUTED"
	StatusFailed   = "FAILED"
	StatusExpired  = "EXPIRED"
)

// Limits and defaults.
const (
	DefaultTTL     = 24 * time.Hour // a request not decided by then expires
	MaxReasonRunes = 1000
	RequestedByAI  = "ai"
	expireBatch    = 100
	executeTimeout = 30 * time.Second
	reclaimAfter   = 2 * executeTimeout // an APPROVED request older than this is not executing
)

// Service stores reports, serves approvals and records decisions. All fields but TTL are
// required.
type Service struct {
	DB     persistence.Querier
	Tx     persistence.TxManager
	Repo   persistence.ApprovalRepo
	Events *events.Recorder
	Exec   *Executor
	Clock  clock.Clock
	Logger *slog.Logger
	TTL    time.Duration // 0: DefaultTTL
	AI     AI            // the operator proxy's AI service (07.03); nil: POST /investigations is 503
	// Decisions is flowforge_approvals_total{status} (08.02, NewDecisions); nil counts nothing.
	Decisions *prometheus.CounterVec
}

// GetApproval returns one request (after expiring overdue ones).
func (s *Service) GetApproval(ctx context.Context, id string) (persistence.ApprovalView, error) {
	if err := s.expire(ctx); err != nil {
		return persistence.ApprovalView{}, err
	}
	return s.Repo.GetApproval(ctx, s.DB, id)
}

// ListApprovals returns one page of requests, newest first (after expiring overdue ones). A
// status filter must be one of the six statuses.
func (s *Service) ListApprovals(ctx context.Context, f persistence.ApprovalFilter, p persistence.Page) ([]persistence.ApprovalView, string, error) {
	if f.Status != "" && !validStatus(f.Status) {
		return nil, "", apperrors.InvalidArgument(fmt.Sprintf("status %q is not one of PENDING, APPROVED, REJECTED, EXECUTED, FAILED, EXPIRED", f.Status))
	}
	if err := s.expire(ctx); err != nil {
		return nil, "", err
	}
	return s.Repo.ListApprovals(ctx, s.DB, f, p)
}

// GetInvestigation returns a report; a pending manual one is first brought up to date (refresh).
func (s *Service) GetInvestigation(ctx context.Context, id string) (persistence.InvestigationView, error) {
	v, err := s.Repo.GetInvestigation(ctx, s.DB, id)
	if err != nil {
		return v, err
	}
	return s.refresh(ctx, v)
}

// ListInvestigations returns one page of reports as stored, newest first, optionally one run's. It
// never asks the AI service (a list would wait on it once per pending row); FinishPending keeps
// manual ones up to date.
func (s *Service) ListInvestigations(ctx context.Context, runID string, p persistence.Page) ([]persistence.InvestigationView, string, error) {
	return s.Repo.ListInvestigations(ctx, s.DB, runID, p)
}

// Approve approves a PENDING request for actor and executes it, returning the request as
// recorded afterwards (EXECUTED or FAILED). Approving a request that is already APPROVED,
// EXECUTED or FAILED returns it unchanged without executing again; a REJECTED or EXPIRED one is
// INVALID_STATE.
func (s *Service) Approve(ctx context.Context, id, actor, reason string) (persistence.ApprovalView, error) {
	reason = strings.TrimSpace(reason)
	if len([]rune(reason)) > MaxReasonRunes {
		return persistence.ApprovalView{}, apperrors.InvalidArgument(fmt.Sprintf("reason is longer than %d characters", MaxReasonRunes))
	}
	a, decided, err := s.decide(ctx, id, StatusApproved, actor, reason)
	if err != nil || (!decided && a.Status != StatusApproved) {
		return a, err
	}
	if !decided { // a repeat on an execution that was cut short (a crash, a transient error)?
		var claimed bool
		if a, claimed, err = s.reclaim(ctx, a); err != nil || !claimed {
			return a, err
		}
	}
	// The approval is committed: run it even if the client goes away, and record the outcome.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), executeTimeout)
	defer cancel()
	status := StatusExecuted
	out, execErr := s.Exec.Execute(ctx, a, actor)
	if execErr != nil && transient(execErr) {
		// Not a refusal: nothing is recorded, so approving again later runs it (reclaim).
		s.Logger.WarnContext(ctx, "approved action interrupted", "approval_id", a.ID, "action_type", a.ActionType, "error", execErr)
		return persistence.ApprovalView{}, apperrors.Unavailable(
			fmt.Sprintf("approval %s was not executed (%s); approve it again in a minute", a.ID, apperrors.FromError(execErr).Message), reclaimAfter, execErr)
	}
	if execErr != nil {
		status = StatusFailed
		out = map[string]any{"error": apperrors.FromError(execErr).Message}
		s.Logger.WarnContext(ctx, "approved action not executed", "approval_id", a.ID, "action_type", a.ActionType, "error", execErr)
	}
	result, err := json.Marshal(out)
	if err != nil {
		return persistence.ApprovalView{}, apperrors.Internal(fmt.Errorf("marshal execution result: %w", err))
	}
	var done persistence.ApprovalView
	err = s.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		v, ok, err := s.Repo.Finish(ctx, tx, a.ID, status, result, s.Clock.Now())
		if err != nil {
			return err
		}
		if !ok { // this request approved or reclaimed it, so nothing else finishes it
			return apperrors.Internal(fmt.Errorf("approval %s left APPROVED before it was finished", a.ID))
		}
		done = v
		return s.record(ctx, tx, statemachine.EventApprovalExecuted, v)
	})
	if err == nil {
		s.counted(status, 1)
	}
	return done, err
}

// Reject rejects a PENDING request for actor with a required reason. Rejecting a REJECTED
// request returns it unchanged; any other status is INVALID_STATE.
func (s *Service) Reject(ctx context.Context, id, actor, reason string) (persistence.ApprovalView, error) {
	reason = strings.TrimSpace(reason)
	switch {
	case reason == "":
		return persistence.ApprovalView{}, apperrors.InvalidArgument("reason is required to reject")
	case len([]rune(reason)) > MaxReasonRunes:
		return persistence.ApprovalView{}, apperrors.InvalidArgument(fmt.Sprintf("reason is longer than %d characters", MaxReasonRunes))
	}
	a, _, err := s.decide(ctx, id, StatusRejected, actor, reason)
	return a, err
}

// decide moves a PENDING request to status and records approval.decided. When it was not
// PENDING it reports decided=false: with the stored request when that is where status leads
// already (the idempotent repeat), else INVALID_STATE.
func (s *Service) decide(ctx context.Context, id, status, actor, reason string) (persistence.ApprovalView, bool, error) {
	if err := s.expire(ctx); err != nil {
		return persistence.ApprovalView{}, false, err
	}
	var a persistence.ApprovalView
	var decided bool
	err := s.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		v, ok, err := s.Repo.Decide(ctx, tx, id, status, actor, reason, s.Clock.Now())
		if err != nil {
			return err
		}
		if ok {
			a, decided = v, true
			return s.record(ctx, tx, statemachine.EventApprovalDecided, v)
		}
		a, err = s.Repo.GetApproval(ctx, tx, id)
		return err
	})
	if err != nil || decided {
		if decided && err == nil {
			s.counted(status, 1)
		}
		return a, decided, err
	}
	repeat := a.Status == status ||
		(status == StatusApproved && (a.Status == StatusExecuted || a.Status == StatusFailed))
	if repeat {
		return a, false, nil
	}
	if a.Status == StatusPending { // it expired between the sweep and the update
		return a, false, apperrors.InvalidState(fmt.Sprintf("approval %s expired at %s", a.ID, a.ExpiresAt.UTC().Format(time.RFC3339)))
	}
	return a, false, apperrors.InvalidState(fmt.Sprintf("approval %s is %s; only a PENDING approval can be %s", a.ID, a.Status, strings.ToLower(status)))
}

// reclaim claims an APPROVED request for execution again when it was decided more than
// reclaimAfter ago, so no execution of it can still be running; otherwise a is returned as is.
func (s *Service) reclaim(ctx context.Context, a persistence.ApprovalView) (persistence.ApprovalView, bool, error) {
	claimed := false
	err := s.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		now := s.Clock.Now()
		v, ok, err := s.Repo.Reclaim(ctx, tx, a.ID, now.Add(-reclaimAfter), now)
		if ok {
			a, claimed = v, true
		}
		return err
	})
	return a, claimed, err
}

// transient reports whether an execution failed for a reason that may pass (the database or
// the deadline), rather than because the executor refused the action.
func transient(err error) bool {
	switch apperrors.FromError(err).Code {
	case apperrors.CodeUnavailable, apperrors.CodeInternal:
		return true
	}
	return false
}

// expire moves overdue PENDING requests to EXPIRED with approval.decided, lazily (whenever
// approvals are read or decided), so no background job is needed.
func (s *Service) expire(ctx context.Context) error {
	expired := 0
	err := s.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		rows, err := s.Repo.Expire(ctx, tx, s.Clock.Now(), expireBatch)
		if err != nil {
			return err
		}
		expired = len(rows) // set on every attempt, so a retried transaction counts once
		for _, a := range rows {
			if err := s.record(ctx, tx, statemachine.EventApprovalDecided, a); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		s.counted(StatusExpired, expired)
	}
	return err
}

func (s *Service) record(ctx context.Context, tx pgx.Tx, t statemachine.EventType, a persistence.ApprovalView) error {
	return s.Events.Record(ctx, tx, events.NewApprovalEvent(t, events.ApprovalPayload{
		ApprovalID: a.ID, RunID: a.RunID, ActionType: a.ActionType, Risk: a.Risk, Status: a.Status, DecidedBy: a.DecidedBy,
	}))
}

func (s *Service) ttl() time.Duration {
	if s.TTL > 0 {
		return s.TTL
	}
	return DefaultTTL
}

func validStatus(s string) bool {
	switch s {
	case StatusPending, StatusApproved, StatusRejected, StatusExecuted, StatusFailed, StatusExpired:
		return true
	}
	return false
}
