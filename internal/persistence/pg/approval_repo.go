package pg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/ids"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/persistence/sqlcgen"
)

// ApprovalRepo implements persistence.ApprovalRepo (task 06.06).
type ApprovalRepo struct {
	ids ids.Generator
}

var _ persistence.ApprovalRepo = (*ApprovalRepo)(nil)

// NewApprovalRepo returns an ApprovalRepo that takes approval ids from g.
func NewApprovalRepo(g ids.Generator) *ApprovalRepo { return &ApprovalRepo{ids: g} }

// UpsertInvestigation implements persistence.ApprovalRepo.
func (r *ApprovalRepo) UpsertInvestigation(ctx context.Context, q persistence.Querier, inv persistence.NewInvestigation) (persistence.InvestigationView, error) {
	row, err := sqlcgen.New(q).UpsertInvestigation(ctx, sqlcgen.UpsertInvestigationParams{
		ID: inv.ID, RunID: text(inv.RunID), TaskID: text(inv.TaskID), Question: inv.Question,
		Status: inv.Status, Result: inv.Result, CompletedAt: timestamptz(inv.CompletedAt), CreatedAt: timestamptz(inv.CreatedAt),
	})
	if err != nil {
		return persistence.InvestigationView{}, fmt.Errorf("upsert investigation %s: %w", inv.ID, err)
	}
	return investigationView(row), nil
}

// FinishInvestigation implements persistence.ApprovalRepo.
func (r *ApprovalRepo) FinishInvestigation(ctx context.Context, q persistence.Querier, inv persistence.NewInvestigation) (persistence.InvestigationView, bool, error) {
	row, err := sqlcgen.New(q).FinishInvestigation(ctx, sqlcgen.FinishInvestigationParams{
		ID: inv.ID, Status: inv.Status, Result: inv.Result, CompletedAt: timestamptz(inv.CompletedAt),
	})
	if errors.Is(err, pgx.ErrNoRows) { // finished already
		return persistence.InvestigationView{}, false, nil
	}
	if err != nil {
		return persistence.InvestigationView{}, false, fmt.Errorf("finish investigation %s: %w", inv.ID, err)
	}
	return investigationView(row), true, nil
}

// GetInvestigation implements persistence.ApprovalRepo.
func (r *ApprovalRepo) GetInvestigation(ctx context.Context, q persistence.Querier, id string) (persistence.InvestigationView, error) {
	row, err := sqlcgen.New(q).GetInvestigation(ctx, id)
	if err != nil {
		return persistence.InvestigationView{}, notFoundOr(err, "investigation "+id)
	}
	return investigationView(row), nil
}

// ListInvestigations implements persistence.ApprovalRepo.
func (r *ApprovalRepo) ListInvestigations(ctx context.Context, q persistence.Querier, runID string, p persistence.Page) ([]persistence.InvestigationView, string, error) {
	at, id, err := cursorArgs(p.Cursor)
	if err != nil {
		return nil, "", err
	}
	limit := p.EffectiveLimit()
	rows, err := sqlcgen.New(q).ListInvestigations(ctx, sqlcgen.ListInvestigationsParams{
		RunID: text(runID), CursorCreatedAt: at, CursorID: id, Lim: limitOf(limit + 1),
	})
	if err != nil {
		return nil, "", fmt.Errorf("list investigations: %w", err)
	}
	rows, next := page(rows, limit, func(r sqlcgen.Investigation) (time.Time, string) { return r.CreatedAt.Time, r.ID })
	out := make([]persistence.InvestigationView, len(rows))
	for i, row := range rows {
		out[i] = investigationView(row)
	}
	return out, next, nil
}

// ListUnfinishedInvestigations implements persistence.ApprovalRepo.
func (r *ApprovalRepo) ListUnfinishedInvestigations(ctx context.Context, q persistence.Querier, limit int) ([]persistence.InvestigationView, error) {
	rows, err := sqlcgen.New(q).ListUnfinishedInvestigations(ctx, limitOf(limit))
	if err != nil {
		return nil, fmt.Errorf("list unfinished investigations: %w", err)
	}
	out := make([]persistence.InvestigationView, len(rows))
	for i, row := range rows {
		out[i] = investigationView(row)
	}
	return out, nil
}

// InsertApproval implements persistence.ApprovalRepo.
func (r *ApprovalRepo) InsertApproval(ctx context.Context, q persistence.Querier, a persistence.NewApproval) (persistence.ApprovalView, bool, error) {
	idx, err := int32Of("proposal_index", a.ProposalIndex)
	if err != nil {
		return persistence.ApprovalView{}, false, err
	}
	row, err := sqlcgen.New(q).InsertApproval(ctx, sqlcgen.InsertApprovalParams{
		ID: r.ids.New(ids.PrefixApproval), RunID: a.RunID, InvestigationID: text(a.InvestigationID), ProposalIndex: idx,
		ActionType: a.ActionType, Proposal: a.Proposal, Risk: a.Risk, ExpiresAt: timestamptz(a.ExpiresAt), RequestedBy: a.RequestedBy,
	})
	if errors.Is(err, pgx.ErrNoRows) { // ON CONFLICT DO NOTHING: the proposal has its request already
		return persistence.ApprovalView{}, false, nil
	}
	if err != nil {
		return persistence.ApprovalView{}, false, fmt.Errorf("insert approval: %w", err)
	}
	return approvalView(row), true, nil
}

// GetApproval implements persistence.ApprovalRepo.
func (r *ApprovalRepo) GetApproval(ctx context.Context, q persistence.Querier, id string) (persistence.ApprovalView, error) {
	row, err := sqlcgen.New(q).GetApproval(ctx, id)
	if err != nil {
		return persistence.ApprovalView{}, notFoundOr(err, "approval "+id)
	}
	return approvalView(row), nil
}

// ListApprovals implements persistence.ApprovalRepo.
func (r *ApprovalRepo) ListApprovals(ctx context.Context, q persistence.Querier, f persistence.ApprovalFilter, p persistence.Page) ([]persistence.ApprovalView, string, error) {
	at, id, err := cursorArgs(p.Cursor)
	if err != nil {
		return nil, "", err
	}
	limit := p.EffectiveLimit()
	rows, err := sqlcgen.New(q).ListApprovals(ctx, sqlcgen.ListApprovalsParams{
		Status: text(f.Status), RunID: text(f.RunID), InvestigationID: text(f.InvestigationID),
		CursorRequestedAt: at, CursorID: id, Lim: limitOf(limit + 1),
	})
	if err != nil {
		return nil, "", fmt.Errorf("list approvals: %w", err)
	}
	rows, next := page(rows, limit, func(r sqlcgen.ApprovalRequest) (time.Time, string) { return r.RequestedAt.Time, r.ID })
	return approvalViews(rows), next, nil
}

// Decide implements persistence.ApprovalRepo.
func (r *ApprovalRepo) Decide(ctx context.Context, q persistence.Querier, id, status, by, reason string, now time.Time) (persistence.ApprovalView, bool, error) {
	row, err := sqlcgen.New(q).DecideApproval(ctx, sqlcgen.DecideApprovalParams{
		ID: id, Status: status, Now: timestamptz(now), DecidedBy: text(by), DecisionReason: text(reason),
	})
	return changed(row, err, "decide approval "+id)
}

// Reclaim implements persistence.ApprovalRepo.
func (r *ApprovalRepo) Reclaim(ctx context.Context, q persistence.Querier, id string, cutoff, now time.Time) (persistence.ApprovalView, bool, error) {
	row, err := sqlcgen.New(q).ReclaimApproval(ctx, sqlcgen.ReclaimApprovalParams{ID: id, Cutoff: timestamptz(cutoff), Now: timestamptz(now)})
	return changed(row, err, "reclaim approval "+id)
}

// Expire implements persistence.ApprovalRepo.
func (r *ApprovalRepo) Expire(ctx context.Context, q persistence.Querier, now time.Time, limit int) ([]persistence.ApprovalView, error) {
	rows, err := sqlcgen.New(q).ExpireApprovals(ctx, sqlcgen.ExpireApprovalsParams{Now: timestamptz(now), Lim: limitOf(limit)})
	if err != nil {
		return nil, fmt.Errorf("expire approvals: %w", err)
	}
	return approvalViews(rows), nil
}

// PendingStats implements persistence.ApprovalRepo.
func (r *ApprovalRepo) PendingStats(ctx context.Context, q persistence.Querier, now time.Time) (int, time.Duration, error) {
	row, err := sqlcgen.New(q).PendingApprovalStats(ctx, timestamptz(now))
	if err != nil {
		return 0, 0, fmt.Errorf("pending approval stats: %w", err)
	}
	return int(row.Pending), time.Duration(max(row.OldestAgeSeconds, 0) * float64(time.Second)), nil
}

// Finish implements persistence.ApprovalRepo.
func (r *ApprovalRepo) Finish(ctx context.Context, q persistence.Querier, id, status string, result json.RawMessage, now time.Time) (persistence.ApprovalView, bool, error) {
	row, err := sqlcgen.New(q).FinishApproval(ctx, sqlcgen.FinishApprovalParams{
		ID: id, Status: status, Now: timestamptz(now), ExecutionResult: result,
	})
	return changed(row, err, "finish approval "+id)
}

// changed maps a conditional UPDATE … RETURNING: no row is (zero, false, nil).
func changed(row sqlcgen.ApprovalRequest, err error, op string) (persistence.ApprovalView, bool, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return persistence.ApprovalView{}, false, nil
	}
	if err != nil {
		return persistence.ApprovalView{}, false, fmt.Errorf("%s: %w", op, err)
	}
	return approvalView(row), true, nil
}

func investigationView(r sqlcgen.Investigation) persistence.InvestigationView {
	return persistence.InvestigationView{
		ID: r.ID, RunID: r.RunID.String, TaskID: r.TaskID.String, Question: r.Question, Status: r.Status,
		Result: r.Result, CreatedAt: r.CreatedAt.Time, CompletedAt: timePtr(r.CompletedAt),
	}
}

func approvalView(r sqlcgen.ApprovalRequest) persistence.ApprovalView {
	return persistence.ApprovalView{
		ID: r.ID, RunID: r.RunID, InvestigationID: r.InvestigationID.String, ProposalIndex: int(r.ProposalIndex),
		ActionType: r.ActionType, Proposal: r.Proposal, Risk: r.Risk, Status: r.Status, RequestedBy: r.RequestedBy,
		RequestedAt: r.RequestedAt.Time, ExpiresAt: r.ExpiresAt.Time, DecidedAt: timePtr(r.DecidedAt),
		DecidedBy: r.DecidedBy.String, DecisionReason: r.DecisionReason.String, ExecutedAt: timePtr(r.ExecutedAt),
		ExecutionResult: r.ExecutionResult,
	}
}

func approvalViews(rows []sqlcgen.ApprovalRequest) []persistence.ApprovalView {
	out := make([]persistence.ApprovalView, len(rows))
	for i, row := range rows {
		out[i] = approvalView(row)
	}
	return out
}
