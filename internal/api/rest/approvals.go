package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/persistence"
)

// Approvals serves the approval and AI report routes (task 06.06): approvals.Service.
type Approvals interface {
	ListApprovals(ctx context.Context, f persistence.ApprovalFilter, p persistence.Page) ([]persistence.ApprovalView, string, error)
	GetApproval(ctx context.Context, id string) (persistence.ApprovalView, error)
	Approve(ctx context.Context, id, actor, reason string) (persistence.ApprovalView, error)
	Reject(ctx context.Context, id, actor, reason string) (persistence.ApprovalView, error)
	ListInvestigations(ctx context.Context, runID string, p persistence.Page) ([]persistence.InvestigationView, string, error)
	GetInvestigation(ctx context.Context, id string) (persistence.InvestigationView, error)
	Investigate(ctx context.Context, runID, question, actor, key string) (persistence.InvestigationView, error) // 07.03
}

// approvalResponse is the Approval schema.
type approvalResponse struct {
	ID              string          `json:"id"`
	RunID           string          `json:"run_id"`
	InvestigationID string          `json:"investigation_id"`
	ProposalIndex   int             `json:"proposal_index"`
	ActionType      string          `json:"action_type"`
	Proposal        json.RawMessage `json:"proposal"`
	Risk            string          `json:"risk"`
	Status          string          `json:"status"`
	RequestedBy     string          `json:"requested_by"`
	RequestedAt     time.Time       `json:"requested_at"`
	ExpiresAt       time.Time       `json:"expires_at"`
	DecidedAt       *time.Time      `json:"decided_at"`
	DecidedBy       *string         `json:"decided_by"`
	DecisionReason  *string         `json:"decision_reason"`
	ExecutedAt      *time.Time      `json:"executed_at"`
	ExecutionResult json.RawMessage `json:"execution_result"`
}

// investigationResponse is the Investigation schema: a stored AI report.
type investigationResponse struct {
	ID          string          `json:"id"`
	RunID       *string         `json:"run_id"`
	TaskID      *string         `json:"task_id"`
	Question    string          `json:"question"`
	Status      string          `json:"status"`
	Result      json.RawMessage `json:"result"`
	CreatedAt   time.Time       `json:"created_at"`
	CompletedAt *time.Time      `json:"completed_at"`
}

// decisionRequest is the ApprovalDecision schema.
type decisionRequest struct {
	Reason string `json:"reason"`
}

func toApproval(a persistence.ApprovalView) approvalResponse {
	return approvalResponse{
		ID: a.ID, RunID: a.RunID, InvestigationID: a.InvestigationID, ProposalIndex: a.ProposalIndex,
		ActionType: a.ActionType, Proposal: orNull(a.Proposal), Risk: a.Risk, Status: a.Status, RequestedBy: a.RequestedBy,
		RequestedAt: a.RequestedAt.UTC(), ExpiresAt: a.ExpiresAt.UTC(), DecidedAt: utc(a.DecidedAt), DecidedBy: strPtr(a.DecidedBy),
		DecisionReason: strPtr(a.DecisionReason), ExecutedAt: utc(a.ExecutedAt), ExecutionResult: orNull(a.ExecutionResult),
	}
}

func toInvestigation(v persistence.InvestigationView) investigationResponse {
	return investigationResponse{
		ID: v.ID, RunID: strPtr(v.RunID), TaskID: strPtr(v.TaskID), Question: v.Question, Status: v.Status,
		Result: orNull(v.Result), CreatedAt: v.CreatedAt.UTC(), CompletedAt: utc(v.CompletedAt),
	}
}

// listApprovals is GET /api/v1/approvals?status=&run_id=&investigation_id=.
func (h *handlers) listApprovals(w http.ResponseWriter, r *http.Request) {
	if !h.hasApprovals(w, r) {
		return
	}
	page, err := pageParams(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	q := r.URL.Query()
	f := persistence.ApprovalFilter{Status: q.Get("status"), RunID: q.Get("run_id"), InvestigationID: q.Get("investigation_id")}
	views, next, err := h.approvals.ListApprovals(r.Context(), f, page)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newList(mapList(views, toApproval), next))
}

// getApproval is GET /api/v1/approvals/{approval_id}.
func (h *handlers) getApproval(w http.ResponseWriter, r *http.Request) {
	if !h.hasApprovals(w, r) {
		return
	}
	a, err := h.approvals.GetApproval(r.Context(), chi.URLParam(r, "approval_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toApproval(a))
}

// approve is POST /api/v1/approvals/{approval_id}/approve: approve and execute; 200 with the
// approval as recorded afterwards (EXECUTED or FAILED; execution_result says what happened).
func (h *handlers) approve(w http.ResponseWriter, r *http.Request) {
	if h.hasApprovals(w, r) {
		h.decide(w, r, h.approvals.Approve)
	}
}

// reject is POST /api/v1/approvals/{approval_id}/reject; a reason is required.
func (h *handlers) reject(w http.ResponseWriter, r *http.Request) {
	if h.hasApprovals(w, r) {
		h.decide(w, r, h.approvals.Reject)
	}
}

func (h *handlers) decide(w http.ResponseWriter, r *http.Request, do func(ctx context.Context, id, actor, reason string) (persistence.ApprovalView, error)) {
	var req decisionRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	a, err := do(r.Context(), chi.URLParam(r, "approval_id"), actor(r), req.Reason)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toApproval(a))
}

// listInvestigations is GET /api/v1/investigations?run_id=.
func (h *handlers) listInvestigations(w http.ResponseWriter, r *http.Request) {
	if !h.hasApprovals(w, r) {
		return
	}
	page, err := pageParams(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	views, next, err := h.approvals.ListInvestigations(r.Context(), r.URL.Query().Get("run_id"), page)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newList(mapList(views, toInvestigation), next))
}

// getInvestigation is GET /api/v1/investigations/{investigation_id}.
func (h *handlers) getInvestigation(w http.ResponseWriter, r *http.Request) {
	if !h.hasApprovals(w, r) {
		return
	}
	v, err := h.approvals.GetInvestigation(r.Context(), chi.URLParam(r, "investigation_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toInvestigation(v))
}

func (h *handlers) hasApprovals(w http.ResponseWriter, r *http.Request) bool {
	if h.approvals == nil {
		writeError(w, r, apperrors.Unavailable("approvals are not configured on this API", 0, nil))
		return false
	}
	return true
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func orNull(b json.RawMessage) json.RawMessage {
	if len(b) == 0 {
		return json.RawMessage("null")
	}
	return b
}
