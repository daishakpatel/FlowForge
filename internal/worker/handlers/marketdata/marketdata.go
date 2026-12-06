// Package marketdata holds the worker handlers of the market-data workflow (task 05.10,
// workflows/market-data-hourly.yaml, docs/architecture/marketdata-workflow.md). They are
// controllers around the long-running processor (ADR-012): each checks or drives the pipeline,
// returns within its task's timeout and is safe to run again (ADR-007).
//
//   - ENSURE_PROCESSOR: waits until the processor's /readyz answers 200.
//   - GENERATE_TICKS: publishes a seeded synthetic batch, once per batch_id (market_tick_batches).
//   - WAIT_FOR_CATCHUP: waits until the live group's lag and the aggregator's dirty set are drained.
//   - QUALITY_CHECK: quality.Load + quality.Check; a failed check fails the task, not retried.
//   - REPLAY_RANGE: one replay.Service job per attempt.
//   - PUBLISH_SUMMARY / NOTIFY: the run's summary as the task result (so a task.succeeded event
//     on flowforge.task-events); PUBLISH_SUMMARY adds the stored windows' digest.
//   - AI_INVESTIGATION: a placeholder until task 06.06; it logs its input and fails.
package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
	"github.com/daishakpatel/flowforge/internal/stream/digest"
	"github.com/daishakpatel/flowforge/internal/stream/monitor"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// The task types, as workflow definitions name them.
const (
	TypeEnsureProcessor = "ENSURE_PROCESSOR"
	TypeGenerateTicks   = "GENERATE_TICKS"
	TypeWaitForCatchup  = "WAIT_FOR_CATCHUP"
	TypeQualityCheck    = "QUALITY_CHECK"
	TypeReplayRange     = "REPLAY_RANGE"
	TypePublishSummary  = "PUBLISH_SUMMARY"
	TypeNotify          = "NOTIFY"
	TypeAIInvestigation = "AI_INVESTIGATION"
)

// The error codes these handlers report (the task's error_code).
const (
	CodeProcessorUnhealthy = "PROCESSOR_UNHEALTHY"          // retryable
	CodeNotCaughtUp        = "NOT_CAUGHT_UP"                // retryable
	CodeQualityFailed      = "QUALITY_FAILED"               // not retryable: the data will not change by retrying
	CodeBatchConflict      = "BATCH_CONFLICT"               // not retryable: batch_id reused with another spec
	CodePublishFailed      = "PUBLISH_FAILED"               // retryable
	CodeSourceUnavailable  = "SOURCE_UNAVAILABLE"           // retryable: TimescaleDB or Kafka unreachable
	CodeReplayInterrupted  = "REPLAY_INTERRUPTED"           // retryable: the attempt ended mid-replay
	CodeReplayFailed       = "REPLAY_FAILED"                // retryable
	CodeReplayExpired      = "REPLAY_EXPIRED"               // not retryable: the range left Kafka's retention
	CodeReplayRunning      = "REPLAY_RUNNING"               // retryable
	CodeAIUnavailable      = "AI_INVESTIGATION_UNAVAILABLE" // not retryable: no handler until 06.06
	CodeNotConfigured      = "HANDLER_NOT_CONFIGURED"       // not retryable: this worker lacks a dependency
)

// Deps are what the handlers use; All registers every handler whatever is nil, and a handler
// whose dependency is nil fails with HANDLER_NOT_CONFIGURED.
type Deps struct {
	Batches   BatchStore
	Publisher producer.Publisher
	Registry  *events.Registry
	Metrics   *producer.Metrics
	Options   producer.Options // topics (tests); zero: market.ticks and market.invalid
	Probe     func(ctx context.Context) error
	Progress  func(ctx context.Context) (Progress, error)
	Load      func(ctx context.Context, s quality.Spec) (quality.Inputs, error)
	Replays   Replayer
	Windows   WindowReader
	Clock     clock.Clock
}

// All returns the market-data handlers, polling every second.
func All(d Deps) []handlers.Handler {
	c := d.Clock
	if c == nil {
		c = clock.Real{}
	}
	return []handlers.Handler{
		&EnsureProcessor{Probe: d.Probe, Clock: c, Every: time.Second},
		&GenerateTicks{Batches: d.Batches, Publisher: d.Publisher, Registry: d.Registry, Metrics: d.Metrics, Options: d.Options, Clock: c},
		&WaitForCatchup{Progress: d.Progress, Clock: c, Every: time.Second},
		&QualityCheck{Load: d.Load},
		&ReplayRange{Replays: d.Replays},
		&Summary{TaskType: TypePublishSummary, Windows: d.Windows},
		&Summary{TaskType: TypeNotify},
		AIInvestigation{},
	}
}

func decode(in json.RawMessage, v any) error {
	if len(in) == 0 {
		return nil
	}
	if err := json.Unmarshal(in, v); err != nil {
		return invalid(fmt.Errorf("decode input: %w", err))
	}
	return nil
}

func invalid(err error) error { return handlers.NonRetryable(handlers.CodeInvalidInput, err) }

func notConfigured(what string) error {
	return handlers.NonRetryable(CodeNotConfigured, fmt.Errorf("this worker has no %s (FF_MD_PG_DSN unset?)", what))
}

// HTTPProbe is ENSURE_PROCESSOR's probe in a deployment: GET url (the processor's /readyz) must
// answer 200.
func HTTPProbe(client *http.Client, url string) func(context.Context) error {
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }() // the body is not read
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("%s answered %d", url, resp.StatusCode)
		}
		return nil
	}
}

// PipelineProgress is WAIT_FOR_CATCHUP's reader in a deployment: group's lag on market.ticks
// (Kafka) and the aggregator's dirty windows (TimescaleDB).
func PipelineProgress(adm *kadm.Client, group string, db mdsqlc.DBTX, c clock.Clock) func(context.Context) (Progress, error) {
	return func(ctx context.Context) (Progress, error) {
		l, err := monitor.ReadLag(ctx, adm, group, producer.TopicTicks, c.Now())
		if err != nil {
			return Progress{}, err
		}
		dirty, err := mdsqlc.New(db).CountDirty(ctx, 1_000_000)
		if err != nil {
			return Progress{}, fmt.Errorf("count dirty windows: %w", err)
		}
		return Progress{Lag: l.Total, DirtyWindows: dirty}, nil
	}
}

// WindowReader reads stored windows for the digest; digest.Read on a pool is one.
type WindowReader func(ctx context.Context, symbols []string, from, to, base time.Time) ([]digest.Row, error)

// DBWindows is the WindowReader of the marketdata database db.
func DBWindows(db mdsqlc.DBTX) WindowReader {
	return func(ctx context.Context, symbols []string, from, to, base time.Time) ([]digest.Row, error) {
		return digest.Read(ctx, db, symbols, from, to, base)
	}
}

// PGBatches is the BatchStore of the marketdata database (market_tick_batches).
type PGBatches struct{ DB mdsqlc.DBTX }

// Claim implements BatchStore.
func (p PGBatches) Claim(ctx context.Context, id string, spec []byte) (StoredBatch, error) {
	r, err := mdsqlc.New(p.DB).ClaimTickBatch(ctx, mdsqlc.ClaimTickBatchParams{BatchID: id, Spec: spec})
	if err != nil {
		return StoredBatch{}, fmt.Errorf("claim batch %s: %w", id, err)
	}
	return StoredBatch{Spec: r.Spec, Published: r.Status == "published", Summary: r.Summary}, nil
}

// MarkPublished implements BatchStore.
func (p PGBatches) MarkPublished(ctx context.Context, id string, summary []byte) error {
	if err := mdsqlc.New(p.DB).MarkTickBatchPublished(ctx, mdsqlc.MarkTickBatchPublishedParams{BatchID: id, Summary: summary}); err != nil {
		return fmt.Errorf("mark batch %s published: %w", id, err)
	}
	return nil
}

// errNotRun is the cause an AI_INVESTIGATION placeholder reports.
var errNotRun = errors.New("AI_INVESTIGATION is a placeholder until task 06.06: its input was logged, no investigation ran")
