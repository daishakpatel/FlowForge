package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/digest"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
	"github.com/daishakpatel/flowforge/internal/stream/replay"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
)

// QualityCheck runs the data-quality check (task 05.09) over stored windows. A passing report is
// the result; a failing one (any critical finding) fails the task with QUALITY_FAILED, not
// retried, its critical findings in the message. Input: {"symbols", "window" (1m), "from", "to",
// "as_of" (default to: a batch's freshness is judged at its own end), "thresholds": {...}}.
type QualityCheck struct {
	Load func(ctx context.Context, s quality.Spec) (quality.Inputs, error) // quality.Load on the pool
}

// Type implements handlers.Handler.
func (*QualityCheck) Type() string { return TypeQualityCheck }

type qualityInput struct {
	Symbols    []string          `json:"symbols"`
	Window     domain.WindowSize `json:"window"`
	From       time.Time         `json:"from"`
	To         time.Time         `json:"to"`
	AsOf       time.Time         `json:"as_of,omitzero"`
	Thresholds struct {
		MinCompleteness     *float64 `json:"min_completeness"`
		MaxStalenessSeconds *float64 `json:"max_staleness_seconds"`
		MaxAnomalies        *int     `json:"max_anomalies"`
		MinGapWindows       *int     `json:"min_gap_windows"`
	} `json:"thresholds"`
}

func (in qualityInput) spec() quality.Spec {
	s := quality.Spec{Symbols: in.Symbols, Size: in.Window, From: in.From, To: in.To, Now: in.AsOf, Thresholds: quality.DefaultThresholds()}
	if s.Size == "" {
		s.Size = domain.Window1m
	}
	if s.Now.IsZero() {
		s.Now = in.To
	}
	t := in.Thresholds
	if t.MinCompleteness != nil {
		s.Thresholds.MinCompleteness = *t.MinCompleteness
	}
	if t.MaxStalenessSeconds != nil {
		s.Thresholds.MaxStaleness = seconds(*t.MaxStalenessSeconds)
	}
	if t.MaxAnomalies != nil {
		s.Thresholds.MaxAnomalies = *t.MaxAnomalies
	}
	if t.MinGapWindows != nil {
		s.Thresholds.MinGapWindows = *t.MinGapWindows
	}
	return s
}

// Execute implements handlers.Handler.
func (q *QualityCheck) Execute(ctx context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	if q.Load == nil {
		return nil, notConfigured("market-data database")
	}
	var in qualityInput
	if err := decode(tc.Input, &in); err != nil {
		return nil, err
	}
	spec := in.spec()
	if err := spec.Validate(); err != nil {
		return nil, invalid(err)
	}
	inputs, err := q.Load(ctx, spec)
	if err != nil {
		return nil, handlers.Retryable(CodeSourceUnavailable, err)
	}
	r := quality.Check(spec, inputs)
	log(tc).Info("market-data quality check", "passed", r.Passed, "completeness", r.Completeness, "findings", len(r.Findings))
	if !r.Passed {
		var critical []string
		for _, f := range r.Findings {
			if f.Severity == quality.SeverityCritical {
				critical = append(critical, strings.TrimSpace(fmt.Sprintf("%s %s: %s", f.Kind, f.Symbol, f.Message)))
			}
		}
		return nil, handlers.NonRetryable(CodeQualityFailed, errors.New(strings.Join(critical, "; ")))
	}
	return json.Marshal(r)
}

// Replayer runs replay jobs; *replay.Service is one.
type Replayer interface {
	Submit(ctx context.Context, s replay.Spec) (replay.Job, error)
	Run(ctx context.Context, id string) (replay.Job, error)
}

// ReplayRange replays a range of market.ticks through the pipeline (task 05.07). The input is a
// replay.Spec without its id: each attempt runs its own job, rpl-<task id>-<attempt>, because a
// job cut short by the attempt's deadline is cancelled for good (replay.Service.Run). Replaying a
// range again is safe: stored ticks are deduplicated and windows recomputed.
type ReplayRange struct{ Replays Replayer }

// Type implements handlers.Handler.
func (*ReplayRange) Type() string { return TypeReplayRange }

// Execute implements handlers.Handler.
func (r *ReplayRange) Execute(ctx context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	if r.Replays == nil {
		return nil, notConfigured("replay service")
	}
	var s replay.Spec
	if err := decode(tc.Input, &s); err != nil {
		return nil, err
	}
	s.ID = fmt.Sprintf("rpl-%s-%d", tc.TaskID, tc.AttemptNumber)
	if err := s.Validate(); err != nil {
		return nil, invalid(err)
	}
	if _, err := r.Replays.Submit(ctx, s); err != nil {
		if errors.Is(err, replay.ErrInvalidSpec) {
			return nil, invalid(err)
		}
		return nil, handlers.Retryable(CodeSourceUnavailable, err)
	}
	job, err := r.Replays.Run(ctx, s.ID)
	switch {
	case errors.Is(err, replay.ErrExpired):
		return nil, handlers.NonRetryable(CodeReplayExpired, err)
	case errors.Is(err, replay.ErrRunning):
		return nil, handlers.Retryable(CodeReplayRunning, err)
	case err != nil:
		return nil, handlers.Retryable(CodeReplayFailed, err)
	}
	log(tc).Info("replay finished", "replay_id", job.ID, "status", job.Status, "events_read", job.EventsRead, "events_written", job.EventsWritten)
	switch job.Status {
	case replay.StatusSucceeded:
		return json.Marshal(job)
	case replay.StatusCancelled:
		return nil, handlers.Retryable(CodeReplayInterrupted, fmt.Errorf("replay %s was cancelled", job.ID))
	default:
		return nil, handlers.Retryable(CodeReplayFailed, fmt.Errorf("replay %s %s: %s", job.ID, job.Status, job.Error))
	}
}

// SummaryResult is PUBLISH_SUMMARY's and NOTIFY's result.
type SummaryResult struct {
	Kind           string          `json:"kind"` // the task type
	BatchID        string          `json:"batch_id,omitempty"`
	Digest         string          `json:"digest,omitempty"` // of the batch's stored windows
	ExpectedDigest string          `json:"expected_digest,omitempty"`
	Windows        int             `json:"windows"`
	Converged      bool            `json:"converged"` // Digest == ExpectedDigest
	Input          json.RawMessage `json:"input"`
}

// Summary is PUBLISH_SUMMARY and NOTIFY: it writes the run's summary as its result, which the
// outbox publishes as task.succeeded on flowforge.task-events, and logs it. Given a batch
// ({"batch": ${tasks.generate_ticks.result}}) and Windows, it also reads the batch's stored
// windows and compares their digest with the expected one.
type Summary struct {
	TaskType string
	Windows  WindowReader
}

// Type implements handlers.Handler.
func (s *Summary) Type() string { return s.TaskType }

// Execute implements handlers.Handler.
func (s *Summary) Execute(ctx context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	var in struct {
		Batch *Batch `json:"batch"`
	}
	if err := decode(tc.Input, &in); err != nil {
		return nil, err
	}
	res := SummaryResult{Kind: s.TaskType, Input: tc.Input}
	if len(res.Input) == 0 {
		res.Input = json.RawMessage(`{}`)
	}
	if b := in.Batch; b != nil && s.Windows != nil {
		rows, err := s.Windows(ctx, b.Spec.Symbols, b.From, ceil(b.To, 5*time.Minute), b.From)
		if err != nil {
			return nil, handlers.Retryable(CodeSourceUnavailable, err)
		}
		res.BatchID, res.Windows, res.Digest, res.ExpectedDigest = b.Spec.BatchID, len(rows), digest.Sum(rows), b.ExpectedDigest
		res.Converged = res.Digest == b.ExpectedDigest
	}
	level := log(tc).Info
	if s.TaskType == TypeNotify {
		level = log(tc).Warn
	}
	level("market-data run summary", "kind", s.TaskType, "batch_id", res.BatchID, "windows", res.Windows, "converged", res.Converged)
	return json.Marshal(res)
}

// AIInvestigation is the AI_INVESTIGATION placeholder until task 06.06 brings the real handler:
// it logs what it was asked and fails, not retried. A failure branch that ends in it therefore
// leaves the run FAILED (00E §3.4: the original failure has no handling task that succeeded),
// which is what the run is until an investigation exists.
type AIInvestigation struct{}

// Type implements handlers.Handler.
func (AIInvestigation) Type() string { return TypeAIInvestigation }

// Execute implements handlers.Handler.
func (AIInvestigation) Execute(_ context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	log(tc).Warn("AI_INVESTIGATION placeholder: logging only", "run_id", tc.RunID, "input", string(tc.Input))
	return nil, handlers.NonRetryable(CodeAIUnavailable, errNotRun)
}
