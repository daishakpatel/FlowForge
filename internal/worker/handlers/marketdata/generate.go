package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/stream/digest"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/stream/source"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// MaxBatchTicks bounds a batch: the expected digest regenerates it in memory.
const MaxBatchTicks = 200_000

// batchIDRE keeps a batch id usable as a key and in logs.
var batchIDRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)

// GenerateSpec is GENERATE_TICKS' input: a seeded synthetic batch (source.Synthetic, simulated
// clock). Start is optional; the first attempt resolves it and stores the whole spec, so every
// later attempt generates the same ticks.
type GenerateSpec struct {
	BatchID string    `json:"batch_id,omitempty"` // default: the run id
	Seed    uint64    `json:"seed"`
	Symbols []string  `json:"symbols"`
	Rate    int       `json:"rate"`  // ticks per second of event time
	Count   int       `json:"count"` // ticks in the batch, 1 to MaxBatchTicks
	Start   time.Time `json:"start,omitzero"`
	Inject  string    `json:"inject,omitempty"` // faults, source.ParseInject syntax ("dup=1%,late=0.5%")
}

// span is how much event time the batch covers.
func (s GenerateSpec) span() time.Duration {
	return time.Duration((int64(s.Count) + int64(s.Rate) - 1) / int64(s.Rate) * int64(time.Second))
}

// end is the end of the batch's last 1m window.
func (s GenerateSpec) end() time.Time { return ceil(s.Start.Add(s.span()), time.Minute) }

func ceil(t time.Time, d time.Duration) time.Time {
	if r := t.Truncate(d); !r.Equal(t) {
		return r.Add(d)
	}
	return t
}

func (s GenerateSpec) synthetic() (*source.Synthetic, error) {
	inj, err := source.ParseInject(s.Inject)
	if err != nil {
		return nil, err
	}
	return source.NewSynthetic(source.Config{Seed: s.Seed, Symbols: s.Symbols, Rate: s.Rate, Start: s.Start,
		Mode: source.ModeSimulated, Inject: inj}, clock.Real{}) // simulated: the clock is not read
}

// validate checks s as of now. A given start must be on a 5-minute boundary (the digest places
// windows relative to it), and the batch must lie within the ticks the processor accepts: ending
// in the past, starting less than domain.MaxTickAge ago.
func (s GenerateSpec) validate(now time.Time) error {
	if !batchIDRE.MatchString(s.BatchID) {
		return fmt.Errorf("batch_id %q must be 1-100 letters, digits, '.', '_' or '-'", s.BatchID)
	}
	if s.Count < 1 || s.Count > MaxBatchTicks {
		return fmt.Errorf("count %d must be 1 to %d", s.Count, MaxBatchTicks)
	}
	if s.Rate < 1 {
		return fmt.Errorf("rate %d must be positive", s.Rate)
	}
	minutes := int(s.span()/time.Minute) + 1
	if windows := len(s.Symbols) * (minutes + minutes/5 + 2); windows > digest.MaxRows {
		return fmt.Errorf("the batch spans about %d windows; a digest reads at most %d (fewer symbols, or a higher rate)", windows, digest.MaxRows)
	}
	if !s.Start.IsZero() {
		switch {
		case !s.Start.Equal(s.Start.Truncate(5 * time.Minute)):
			return fmt.Errorf("start %s must be on a 5-minute boundary", s.Start)
		case s.end().After(now):
			return fmt.Errorf("the batch [%s, %s) must end in the past", s.Start, s.end())
		case s.Start.Before(now.Add(-domain.MaxTickAge)):
			return fmt.Errorf("start %s is older than %s: its ticks would be rejected", s.Start, domain.MaxTickAge)
		}
	} else {
		s.Start = time.Unix(0, 0) // only the rest of the spec is checked here
	}
	_, err := s.synthetic() // symbols, rate and inject, as the generator checks them
	return err
}

// sameAs reports whether stored is the batch s asks for: the same generator inputs, and the same
// start when s gives one.
func (s GenerateSpec) sameAs(stored GenerateSpec) bool {
	return s.Seed == stored.Seed && slices.Equal(s.Symbols, stored.Symbols) && s.Rate == stored.Rate &&
		s.Count == stored.Count && s.Inject == stored.Inject && (s.Start.IsZero() || s.Start.Equal(stored.Start))
}

// defaultStart places a batch on a 5-minute boundary (so its windows are whole and its digest
// stable) ending at least a minute before now (ticks from the future are rejected). A batch of at
// most 5 minutes of event time then has its first window end less than 10 minutes before now,
// within the processor's default max lateness even when live ticks have moved the watermark to
// now; a longer one may lose its first windows on a topic with live traffic.
func defaultStart(now time.Time, s GenerateSpec) time.Time {
	return now.Add(-s.span() - time.Minute).Truncate(5 * time.Minute).UTC()
}

// CanonicalSpec is workflows/market-data-hourly.yaml's batch, placed as of now; its digest is
// testdata/golden/market-data-hourly.sha256 whatever now is.
func CanonicalSpec(now time.Time) GenerateSpec {
	s := GenerateSpec{BatchID: "canonical", Seed: 42, Symbols: []string{"ACME", "BETA", "GAMMA"}, Rate: 20, Count: 6000}
	s.Start = defaultStart(now, s)
	return s
}

// ExpectedDigest is the digest of the windows s should produce once processed (digest.FromTicks
// of its valid ticks, relative to its start). It is "" for a batch with injected faults: which
// late ticks count depends on the processor's lateness settings.
func ExpectedDigest(ctx context.Context, s GenerateSpec) (string, error) {
	if s.Inject != "" {
		return "", nil
	}
	ticks, err := s.Ticks(ctx)
	if err != nil {
		return "", err
	}
	rows, err := digest.FromTicks(ticks, s.Start)
	if err != nil {
		return "", err
	}
	return digest.Sum(rows), nil
}

// Ticks generates the batch's ticks, as GENERATE_TICKS publishes them (the streaming fault suite
// feeds them to the pipeline itself).
func (s GenerateSpec) Ticks(ctx context.Context) ([]domain.Tick, error) {
	src, err := s.synthetic()
	if err != nil {
		return nil, err
	}
	ticks := make([]domain.Tick, 0, s.Count)
	for range s.Count {
		t, err := src.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		ticks = append(ticks, t)
	}
	return ticks, nil
}

// StoredBatch is a market_tick_batches row as GenerateTicks reads it.
type StoredBatch struct {
	Spec      []byte // the GenerateSpec the first attempt stored
	Published bool
	Summary   []byte // producer.Summary, once published
}

// BatchStore records batches (PGBatches; a fake in tests).
type BatchStore interface {
	// Claim stores spec under id unless id exists, and returns the stored row either way.
	Claim(ctx context.Context, id string, spec []byte) (StoredBatch, error)
	MarkPublished(ctx context.Context, id string, summary []byte) error
}

// Batch is GENERATE_TICKS' result; later tasks template its fields
// (${tasks.generate_ticks.result.from}).
type Batch struct {
	Spec             GenerateSpec `json:"spec"`
	Symbols          []string     `json:"symbols"`
	From             time.Time    `json:"from"` // the batch's first window
	To               time.Time    `json:"to"`   // the end of its last 1m window
	Published        int          `json:"published"`
	Rejected         int          `json:"rejected"` // invalid ticks sent to market.invalid
	AlreadyPublished bool         `json:"already_published"`
	ExpectedDigest   string       `json:"expected_digest,omitempty"`
}

// GenerateTicks publishes a GenerateSpec batch to market.ticks, at most once per batch_id: a
// published batch is returned without publishing again. An attempt that failed midway leaves the
// batch unpublished, and the next one sends it whole; the ticks it repeats carry the same event
// ids, so the processor stores them once. Two attempts running at the same moment (a stale one
// and its retry) may both publish; the duplicates are deduplicated the same way.
type GenerateTicks struct {
	Batches   BatchStore
	Publisher producer.Publisher
	Registry  *events.Registry
	Metrics   *producer.Metrics
	Options   producer.Options
	Clock     clock.Clock
}

// Type implements handlers.Handler.
func (*GenerateTicks) Type() string { return TypeGenerateTicks }

// Execute implements handlers.Handler.
func (g *GenerateTicks) Execute(ctx context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	if g.Batches == nil || g.Publisher == nil {
		return nil, notConfigured("market-data database or Kafka producer")
	}
	var want GenerateSpec
	if err := decode(tc.Input, &want); err != nil {
		return nil, err
	}
	if want.BatchID == "" {
		want.BatchID = tc.RunID
	}
	if err := want.validate(g.Clock.Now()); err != nil {
		return nil, invalid(err)
	}
	spec, stored, err := g.claim(ctx, want)
	if err != nil {
		return nil, err
	}
	b := Batch{Spec: spec, Symbols: spec.Symbols, From: spec.Start, To: spec.end(), AlreadyPublished: stored.Published}
	if b.ExpectedDigest, err = ExpectedDigest(ctx, spec); err != nil {
		return nil, invalid(err)
	}
	var sum producer.Summary
	if stored.Published {
		if err := json.Unmarshal(stored.Summary, &sum); err != nil {
			return nil, handlers.Retryable(CodeSourceUnavailable, fmt.Errorf("read batch %s summary: %w", spec.BatchID, err))
		}
	} else if sum, err = g.publish(ctx, spec); err != nil {
		return nil, err
	}
	b.Published, b.Rejected = sum.Published, sum.Rejected+sum.ForcedInvalid
	log(tc).Info("market-data batch", "batch_id", spec.BatchID, "published", b.Published, "rejected", b.Rejected,
		"already_published", b.AlreadyPublished, "from", b.From, "to", b.To)
	return json.Marshal(b)
}

// claim stores want (its start resolved) or reads the batch already stored under its id.
func (g *GenerateTicks) claim(ctx context.Context, want GenerateSpec) (GenerateSpec, StoredBatch, error) {
	resolved := want
	if resolved.Start.IsZero() {
		resolved.Start = defaultStart(g.Clock.Now(), want)
	}
	raw, err := json.Marshal(resolved)
	if err != nil {
		return GenerateSpec{}, StoredBatch{}, invalid(err)
	}
	stored, err := g.Batches.Claim(ctx, want.BatchID, raw)
	if err != nil {
		return GenerateSpec{}, StoredBatch{}, handlers.Retryable(CodeSourceUnavailable, err)
	}
	var spec GenerateSpec
	if err := json.Unmarshal(stored.Spec, &spec); err != nil {
		return GenerateSpec{}, StoredBatch{}, handlers.Retryable(CodeSourceUnavailable, fmt.Errorf("read batch %s: %w", want.BatchID, err))
	}
	if !want.sameAs(spec) {
		return GenerateSpec{}, StoredBatch{}, handlers.NonRetryable(CodeBatchConflict,
			fmt.Errorf("batch %s already exists with another spec (seed %d, %d ticks at %d/s)", want.BatchID, spec.Seed, spec.Count, spec.Rate))
	}
	return spec, stored, nil
}

func (g *GenerateTicks) publish(ctx context.Context, spec GenerateSpec) (producer.Summary, error) {
	src, err := spec.synthetic()
	if err != nil {
		return producer.Summary{}, invalid(err)
	}
	p := producer.New(g.Publisher, g.Registry, g.Clock, g.Metrics, g.Options)
	sum, err := producer.Run(ctx, src, p, producer.RunOptions{Count: spec.Count})
	if err != nil {
		return producer.Summary{}, handlers.Retryable(CodePublishFailed, fmt.Errorf("publish batch %s: %w", spec.BatchID, err))
	}
	raw, err := json.Marshal(sum)
	if err != nil {
		return producer.Summary{}, invalid(err)
	}
	if err := g.Batches.MarkPublished(ctx, spec.BatchID, raw); err != nil {
		return producer.Summary{}, handlers.Retryable(CodeSourceUnavailable, err) // the retry republishes: deduplicated downstream
	}
	return sum, nil
}
