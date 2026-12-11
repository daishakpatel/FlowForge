package approvals

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
)

// AI is the AI service as the operator proxy uses it (07.03). The worker's AI_INVESTIGATION
// handler (handlers/aiinvestigation.Handler) implements it, so a manual investigation takes the
// same path to the AI service as a workflow's.
type AI interface {
	// Submit starts an investigation (POST /ai/v1/investigations); repeating an id is harmless.
	Submit(ctx context.Context, req map[string]any) error
	// Fetch reads one (GET /ai/v1/investigations/{id}): its status and, once finished, its result.
	Fetch(ctx context.Context, id string) (status string, result json.RawMessage, err error)
}

// MaxQuestionRunes bounds an investigation's question, as the AI_INVESTIGATION handler does.
const MaxQuestionRunes = 4000

const statusPending = "pending" // a manual investigation the AI service has not finished

// GiveUpAfter is how long a manual investigation may stay unfinished before it is stored as
// failed: far past the AI service's own 120 s budget, so the AI service lost it or is down.
const GiveUpAfter = 30 * time.Minute

// finishBatch is how many unfinished investigations one FinishPending pass looks at.
const finishBatch = 50

// Investigate asks the AI service to investigate runID for actor and records the investigation as
// pending (POST /api/v1/investigations, operator). An empty question asks why the run failed. With
// key (the request's Idempotency-Key) a repeat is the same investigation. Nothing is recorded when
// the AI service cannot be reached, or refuses the request (400). The report, and the approval
// requests its proposals make, are stored by FinishPending, or by an earlier GetInvestigation.
func (s *Service) Investigate(ctx context.Context, runID, question, actor, key string) (persistence.InvestigationView, error) {
	question = strings.TrimSpace(question)
	switch {
	case runID == "":
		return persistence.InvestigationView{}, apperrors.InvalidArgument("run_id is required")
	case utf8.RuneCountInString(question) > MaxQuestionRunes:
		return persistence.InvestigationView{}, apperrors.InvalidArgument(fmt.Sprintf("the question is longer than %d characters", MaxQuestionRunes))
	case s.AI == nil:
		return persistence.InvestigationView{}, apperrors.Unavailable("the AI service is not configured on this API (FF_AI_TOKEN)", 0, nil)
	}
	if _, err := s.Exec.Runs.Get(ctx, runID); err != nil {
		return persistence.InvestigationView{}, err
	}
	if question == "" {
		question = fmt.Sprintf("Why did run %s fail, and what should an operator do?", runID)
	}
	id, err := investigationID(runID, actor, key)
	if err != nil {
		return persistence.InvestigationView{}, err
	}
	if err := s.AI.Submit(ctx, map[string]any{
		"investigation_id": id, "question": question, "run_id": runID, "requested_by": actor,
	}); err != nil {
		s.Logger.WarnContext(ctx, "AI service did not take an investigation", "run_id", runID, "error", err)
		if _, retryable := handlers.Classify(err); !retryable {
			return persistence.InvestigationView{}, apperrors.InvalidArgument("the AI service refused the request: " + err.Error())
		}
		return persistence.InvestigationView{}, apperrors.Unavailable("the AI service could not be reached; try again", 0, err)
	}
	return s.Repo.UpsertInvestigation(ctx, s.DB, persistence.NewInvestigation{
		ID: id, RunID: runID, Question: question, Status: statusPending, CreatedAt: s.Clock.Now(),
	})
}

// investigationID is stable for one (run, actor, key), random without a key.
func investigationID(runID, actor, key string) (string, error) {
	if key != "" {
		sum := sha256.Sum256([]byte(runID + "|" + actor + "|" + key))
		return hex.EncodeToString(sum[:16]), nil
	}
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("investigation id: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// FinishPending stores every manual investigation the AI service has finished since it was last
// looked at, with its approval requests, so they appear without anyone opening the report. The
// API runs it every few seconds; an error is one investigation's, and the others still run.
func (s *Service) FinishPending(ctx context.Context) error {
	if s.AI == nil {
		return nil
	}
	views, err := s.Repo.ListUnfinishedInvestigations(ctx, s.DB, finishBatch)
	if err != nil {
		return err
	}
	var errs []error
	for _, v := range views {
		if _, err := s.refresh(ctx, v); err != nil {
			errs = append(errs, fmt.Errorf("investigation %s: %w", v.ID, err))
		}
	}
	return errors.Join(errs...)
}

// refresh brings a pending investigation up to date: a finished one is stored (with its approval
// requests) and returned; an unfinished one is returned with the AI service's status. Errors
// reaching the AI service are logged and the stored row is returned: a reader still gets an answer.
// Past GiveUpAfter an unfinished investigation is stored as failed.
func (s *Service) refresh(ctx context.Context, v persistence.InvestigationView) (persistence.InvestigationView, error) {
	if v.CompletedAt != nil || s.AI == nil {
		return v, nil
	}
	status, result, err := s.AI.Fetch(ctx, v.ID)
	if err != nil || !reportStatuses[status] {
		if s.Clock.Now().Sub(v.CreatedAt) > GiveUpAfter {
			return s.giveUp(ctx, v)
		}
		if err != nil {
			s.Logger.WarnContext(ctx, "AI service unreachable; the investigation stays pending", "investigation_id", v.ID, "error", err)
			return v, nil
		}
		v.Status = status // pending or running, as the AI service says
		return v, nil
	}
	// Postgres jsonb refuses \u0000 (the worker path strips it too, aiinvestigation.go); a quoted log line can carry one.
	result = bytes.ReplaceAll(result, []byte(`\u0000`), []byte(`�`))
	var r report
	if why := parseReport(result, &r); why != "" {
		s.Logger.WarnContext(ctx, "AI report not stored", "investigation_id", v.ID, "error", why)
		r = report{Status: "failed"}
		result, _ = json.Marshal(map[string]any{
			"status": "failed", "summary": "The AI service sent a report FlowForge could not read.", "limitations": []string{why},
		})
	}
	return s.finish(ctx, v, r, result)
}

// giveUp stores v as failed: the AI service did not finish it within GiveUpAfter.
func (s *Service) giveUp(ctx context.Context, v persistence.InvestigationView) (persistence.InvestigationView, error) {
	why := fmt.Sprintf("The AI service did not finish this investigation within %d minutes.", int(GiveUpAfter.Minutes()))
	s.Logger.WarnContext(ctx, "AI investigation given up", "investigation_id", v.ID)
	result, err := json.Marshal(map[string]any{"status": "failed", "summary": why, "limitations": []string{why}})
	if err != nil {
		return v, err
	}
	return s.finish(ctx, v, report{Status: "failed"}, result)
}

// finish stores v's report r (raw result) and the approval requests its proposals make, once.
func (s *Service) finish(ctx context.Context, v persistence.InvestigationView, r report, result json.RawMessage) (persistence.InvestigationView, error) {
	out := v
	err := s.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		done, finished, err := s.Repo.FinishInvestigation(ctx, tx, persistence.NewInvestigation{
			ID: v.ID, Status: r.Status, Result: result, CompletedAt: s.Clock.Now(),
		})
		if err != nil || !finished { // another reader stored it first
			return err
		}
		out = done
		_, _, err = s.storeProposals(ctx, tx, v.RunID, v.ID, r)
		return err
	})
	if err != nil {
		return v, err
	}
	if out.CompletedAt == nil { // stored by another reader in the meantime
		return s.Repo.GetInvestigation(ctx, s.DB, v.ID)
	}
	return out, nil
}
