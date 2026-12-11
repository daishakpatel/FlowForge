package rest

import (
	"net/http"

	"github.com/daishakpatel/flowforge/internal/api/service"
	"github.com/daishakpatel/flowforge/internal/apperrors"
)

// createInvestigationRequest is the CreateInvestigationRequest schema.
type createInvestigationRequest struct {
	RunID    string `json:"run_id"`
	Question string `json:"question"`
}

// createInvestigation is POST /api/v1/investigations (07.03, operator): the operator proxy to the
// AI service. It answers 202 with the pending investigation; reading it later stores the report
// and its approval requests once the AI service has finished. Idempotency-Key makes a repeat the
// same investigation.
func (h *handlers) createInvestigation(w http.ResponseWriter, r *http.Request) {
	if !h.hasApprovals(w, r) {
		return
	}
	var req createInvestigationRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, r, err)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len([]rune(key)) > service.MaxIdempotencyKeyRune {
		writeError(w, r, apperrors.InvalidArgument("Idempotency-Key is too long"))
		return
	}
	v, err := h.approvals.Investigate(r.Context(), req.RunID, req.Question, actor(r), key)
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.Header().Set("Location", "/api/v1/investigations/"+v.ID)
	writeJSON(w, http.StatusAccepted, toInvestigation(v))
}
