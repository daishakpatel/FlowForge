package approvals

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
	"github.com/daishakpatel/flowforge/internal/workflow/statemachine"
)

// Report limits: a report outside them is not stored and makes no approvals.
const (
	maxProposals     = 20
	maxProposalBytes = 16 << 10
)

// reportStatuses are the statuses of a finished AI report (00E §10).
var reportStatuses = map[string]bool{"completed": true, "insufficient_evidence": true, "failed": true}

// taskResult is an AI_INVESTIGATION task's result as the worker sends it
// (handlers/aiinvestigation.Result); TaskResult stores Report and keeps the rest.
type taskResult struct {
	InvestigationID string          `json:"investigation_id"`
	Question        string          `json:"question"`
	Status          string          `json:"status"`
	Summary         string          `json:"summary"`
	ReportRef       string          `json:"report_ref"`
	Report          json.RawMessage `json:"report,omitempty"`
}

// stored is the task result kept after the report is stored: small, so templating and the
// run's task list stay cheap; the report itself is at GET /api/v1/investigations/{id}.
type stored struct {
	InvestigationID string    `json:"investigation_id"`
	Status          string    `json:"status"`
	Summary         string    `json:"summary"`
	ReportRef       string    `json:"report_ref,omitempty"` // absent when the report was not stored
	ApprovalIDs     []string  `json:"approval_ids"`
	Skipped         []skipped `json:"skipped_proposals,omitempty"`
	ReportError     string    `json:"report_error,omitempty"`
}

// skipped is a proposal that got no approval request, and why.
type skipped struct {
	Index      int    `json:"index"`
	ActionType string `json:"action_type"`
	Reason     string `json:"reason"`
}

type report struct {
	Status    string            `json:"status"`
	Summary   string            `json:"summary"`
	Proposals []json.RawMessage `json:"proposals"`
}

type proposal struct {
	ActionType string `json:"action_type"`
	Risk       string `json:"risk"`
}

// TaskResult implements workerapi.ResultHook: in the transaction that completes a task, it
// stores a succeeded AI_INVESTIGATION task's report and approval requests and returns the slim
// result the task keeps (any other task's result is returned unchanged). A report that does not
// parse is not stored; the task still succeeds, with report_error in its result. Only database
// errors are returned, and they roll the completion back.
func (s *Service) TaskResult(ctx context.Context, tx pgx.Tx, t persistence.TaskView, result json.RawMessage) (json.RawMessage, error) {
	if t.Type != model.TaskTypeAIInvestigation {
		return result, nil
	}
	var in taskResult
	var r report
	if err := json.Unmarshal(result, &in); err != nil || in.InvestigationID == "" {
		return s.unstored(ctx, t, in, errors.New("the result has no investigation_id"))
	}
	if err := json.Unmarshal(in.Report, &r); err != nil || !reportStatuses[r.Status] {
		return s.unstored(ctx, t, in, fmt.Errorf("the report is missing or has an unknown status"))
	}
	if len(r.Proposals) > maxProposals {
		return s.unstored(ctx, t, in, fmt.Errorf("the report has %d proposals; at most %d are taken", len(r.Proposals), maxProposals))
	}
	now := s.Clock.Now()
	if _, err := s.Repo.UpsertInvestigation(ctx, tx, persistence.NewInvestigation{
		ID: in.InvestigationID, RunID: t.RunID, TaskID: t.ID, Question: in.Question, Status: r.Status,
		Result: in.Report, CompletedAt: now,
	}); err != nil {
		return nil, err
	}
	out := stored{InvestigationID: in.InvestigationID, Status: r.Status, Summary: r.Summary, ReportRef: in.ReportRef, ApprovalIDs: []string{}}
	for i, raw := range r.Proposals {
		var p proposal
		if why := check(raw, &p); why != "" {
			out.Skipped = append(out.Skipped, skipped{Index: i, ActionType: p.ActionType, Reason: why})
			continue
		}
		a, created, err := s.Repo.InsertApproval(ctx, tx, persistence.NewApproval{
			RunID: t.RunID, InvestigationID: in.InvestigationID, ProposalIndex: i, ActionType: p.ActionType,
			Proposal: raw, Risk: p.Risk, ExpiresAt: now.Add(s.ttl()), RequestedBy: RequestedByAI,
		})
		if err != nil {
			return nil, err
		}
		if created {
			if err := s.record(ctx, tx, statemachine.EventApprovalRequested, a); err != nil {
				return nil, err
			}
		}
	}
	// The ids, including those an earlier store of this report created.
	rows, _, err := s.Repo.ListApprovals(ctx, tx, persistence.ApprovalFilter{InvestigationID: in.InvestigationID}, persistence.Page{Limit: maxProposals})
	if err != nil {
		return nil, err
	}
	for i := len(rows) - 1; i >= 0; i-- { // oldest first
		out.ApprovalIDs = append(out.ApprovalIDs, rows[i].ID)
	}
	return json.Marshal(out)
}

// check decodes a proposal and reports why it gets no request ("" when it does): only the
// executor's allow-list becomes an approval, and nothing else can ever execute.
func check(raw json.RawMessage, p *proposal) string {
	if len(raw) > maxProposalBytes {
		return fmt.Sprintf("larger than %d bytes", maxProposalBytes)
	}
	if err := json.Unmarshal(raw, p); err != nil {
		return "not a JSON object with action_type and risk"
	}
	if !Executable(p.ActionType) {
		return "not an action FlowForge executes"
	}
	switch p.Risk {
	case "low", "medium", "high":
		return ""
	}
	return "risk is not low, medium or high"
}

// unstored keeps a result whose report cannot be stored, without the report, and logs why.
func (s *Service) unstored(ctx context.Context, t persistence.TaskView, in taskResult, why error) (json.RawMessage, error) {
	s.Logger.WarnContext(ctx, "AI report not stored", "run_id", t.RunID, "task_id", t.ID, "error", why)
	return json.Marshal(stored{
		InvestigationID: in.InvestigationID, Status: in.Status, Summary: in.Summary,
		ApprovalIDs: []string{}, ReportError: why.Error(),
	})
}
