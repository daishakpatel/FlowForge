package processor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// ErrBackpressure means "wait", not "broken", when a step's error wraps it: the batch is retried as
// usual, but the wait is not logged or counted as a failure (aggregator.ErrBacklogFull wraps it).
var ErrBackpressure = errors.New("backpressure")

// Consumer is the part of *kafka.Consumer the pipeline uses.
type Consumer interface {
	Poll(ctx context.Context, maxRecords int) ([]*kgo.Record, error)
	Commit(ctx context.Context, recs ...*kgo.Record) error
}

// DirtyWindow is an aggregate window that a batch added ticks to.
type DirtyWindow struct {
	Symbol string
	Window domain.Window
}

// WindowSink learns which windows a stored batch touched, before the batch is committed, so they
// can be (re)aggregated (task 05.05). MarkDirty must be idempotent: a retried batch repeats it.
type WindowSink interface {
	MarkDirty(ctx context.Context, ws []DirtyWindow) error
}

type noSink struct{}

func (noSink) MarkDirty(context.Context, []DirtyWindow) error { return nil }

// Config is the pipeline's behaviour (config.Processor supplies it).
type Config struct {
	Group, Topic, InvalidTopic   string
	BatchSize                    int
	BatchMaxWait                 time.Duration
	AllowedLateness, MaxLateness time.Duration
	KeepRaw                      bool
}

// Deps are the pipeline's collaborators. Sink and Logger are optional.
type Deps struct {
	Consumer Consumer
	DLQ      Publisher
	Store    Store
	Sink     WindowSink
	Registry *events.Registry
	Clock    clock.Clock
	Metrics  *Metrics
	Logger   *slog.Logger
}

// Pipeline consumes, validates and stores ticks, one batch at a time (FR-KAFKA-06/07).
type Pipeline struct {
	cfg Config
	Deps
}

// New returns a pipeline; Run starts it.
func New(cfg Config, d Deps) *Pipeline {
	if d.Sink == nil {
		d.Sink = noSink{}
	}
	if d.Logger == nil {
		d.Logger = slog.New(slog.DiscardHandler)
	}
	return &Pipeline{cfg: cfg, Deps: d}
}

// Run processes batches until ctx ends, then returns nil; a batch in flight is abandoned
// uncommitted, so its records are redelivered. Per batch: poll at most BatchSize records for at
// most BatchMaxWait; decode and classify each; publish the rejects to the DLQ; store the ticks and
// the partitions' ingest state in one transaction; mark the touched windows dirty; then commit the
// offsets. A failing step is retried with backoff, never skipped, so nothing is committed before
// it is durable (docs/architecture/stream-processor.md).
func (p *Pipeline) Run(ctx context.Context) error {
	pollFailures := 0
	for ctx.Err() == nil {
		pctx, cancel := context.WithTimeout(ctx, p.cfg.BatchMaxWait)
		recs, err := p.Consumer.Poll(pctx, p.cfg.BatchSize)
		cancel()
		switch {
		case errors.Is(err, kafka.ErrClosed):
			return err
		case err != nil:
			p.Logger.WarnContext(ctx, "stream: poll failed", "err", err, "records", len(recs))
			if len(recs) == 0 { // an error returned at once would otherwise spin
				p.Metrics.BatchFailures.WithLabelValues(stagePoll).Inc()
				if p.Clock.Sleep(ctx, backoff(pollFailures)) != nil {
					return nil
				}
				pollFailures++
				continue
			}
		}
		pollFailures = 0
		if len(recs) == 0 {
			continue
		}
		if err := p.handle(ctx, recs); err != nil {
			if ctx.Err() != nil {
				return nil // ctx ended mid-batch; the batch stays uncommitted
			}
			return err // a bug (a DLQ record that fails its own schema): stop rather than skip records
		}
	}
	return nil
}

// batch is what one poll decided: computed once, so every retry of its side effects is the same.
type batch struct {
	dlq    []*kgo.Record
	rows   []Row
	states []PartitionState
	dirty  []DirtyWindow

	dlqReasons map[domain.Reason]int
	late       int // stored late (recompute)
}

func (p *Pipeline) handle(ctx context.Context, recs []*kgo.Record) error {
	var states map[int32]PartitionState
	if err := p.retry(ctx, stageDB, func() (err error) {
		states, err = p.Store.States(ctx)
		return err
	}); err != nil {
		return err
	}
	b, err := p.plan(recs, newWatermarks(states))
	if err != nil {
		return err
	}
	if len(b.dlq) > 0 {
		if err := p.retry(ctx, stageDLQ, func() error { return p.DLQ.Produce(ctx, b.dlq...) }); err != nil {
			return err
		}
	}
	var inserted int64
	if err := p.retry(ctx, stageDB, func() (err error) {
		start := p.Clock.Now()
		inserted, err = p.Store.Persist(ctx, b.rows, b.states)
		if err == nil {
			p.Metrics.DBWrite.Observe(p.Clock.Now().Sub(start).Seconds())
		}
		return err
	}); err != nil {
		return err
	}
	// Counted once the batch is durable; a batch redone after a crash before this point counts once.
	for r, n := range b.dlqReasons {
		p.Metrics.DLQ.WithLabelValues(string(r)).Add(float64(n))
	}
	p.Metrics.Late.WithLabelValues(lateDLQ).Add(float64(b.dlqReasons[domain.ReasonTooLate]))
	p.Metrics.Inserted.Add(float64(inserted))
	p.Metrics.Duplicates.Add(float64(int64(len(b.rows)) - inserted))
	p.Metrics.Late.WithLabelValues(lateRecompute).Add(float64(b.late))
	if len(b.dirty) > 0 {
		if err := p.retry(ctx, stageSink, func() error { return p.Sink.MarkDirty(ctx, b.dirty) }); err != nil {
			return err
		}
	}
	if err := p.Consumer.Commit(ctx, recs...); err != nil {
		// Everything is durable and idempotent: the next owner of these records redoes them as
		// duplicates. Not retried here, since a failed commit usually means the partition moved.
		p.Logger.WarnContext(ctx, "stream: commit failed; the batch will be redelivered", "err", err, "records", len(recs))
	}
	return nil
}

// plan decodes and classifies recs (of one poll, each partition in offset order) against the
// partitions' stored state.
func (p *Pipeline) plan(recs []*kgo.Record, marks watermarks) (batch, error) {
	now := p.Clock.Now()
	b := batch{dlqReasons: map[domain.Reason]int{}}
	states := map[int32]*PartitionState{}
	seen := map[DirtyWindow]bool{}
	var order []int32
	for _, r := range recs {
		st := states[r.Partition]
		if st == nil {
			st = &PartitionState{Partition: r.Partition}
			states[r.Partition] = st
			order = append(order, r.Partition)
		}
		st.LastOffset = max(st.LastOffset, r.Offset)

		t, reason, detail := Decode(p.Registry, r.Value, now)
		late := false
		if reason == domain.ReasonNone {
			switch marks.classify(r.Partition, t, p.cfg.AllowedLateness, p.cfg.MaxLateness) {
			case domain.TooLate:
				if marks.redelivered(r.Partition, r.Offset) {
					// Stored (or DLQ'd) by an attempt whose commit was lost: leave both as they are,
					// but mark its windows dirty in case that attempt stopped before doing so.
					b.markDirty(t, seen)
					continue
				}
				reason, detail = domain.ReasonTooLate, fmt.Sprintf("event time %s is over %s behind its partition's watermark", t.EventTime.Format(time.RFC3339Nano), p.cfg.MaxLateness)
			case domain.LateRecompute:
				late = true
			}
		}
		if reason != domain.ReasonNone {
			d, err := dlqRecord(p.Registry, p.cfg.InvalidTopic, r, reason, detail, now)
			if err != nil {
				return batch{}, err
			}
			b.dlq = append(b.dlq, d)
			b.dlqReasons[reason]++
			continue
		}
		row := Row{Tick: t, Partition: r.Partition, Offset: r.Offset, Late: late}
		if p.cfg.KeepRaw {
			row.Raw = storableJSON(r.Value)
		}
		b.rows = append(b.rows, row)
		if late {
			b.late++
		}
		marks.observe(r.Partition, t.EventTime)
		if t.EventTime.After(st.MaxEventTime) {
			st.MaxEventTime = t.EventTime
		}
		b.markDirty(t, seen)
	}
	for _, part := range order {
		b.states = append(b.states, *states[part])
	}
	return b, nil
}

// markDirty adds t's 1m and 5m windows to the batch's dirty set once.
func (b *batch) markDirty(t domain.Tick, seen map[DirtyWindow]bool) {
	for _, size := range domain.WindowSizes() {
		w, _ := domain.WindowFor(t.EventTime, size) // the sizes are valid
		if dw := (DirtyWindow{Symbol: t.Symbol, Window: w}); !seen[dw] {
			seen[dw] = true
			b.dirty = append(b.dirty, dw)
		}
	}
}

// retry runs op until it succeeds, waiting a capped, doubling backoff after each failure; it
// returns an error only when ctx ends.
func (p *Pipeline) retry(ctx context.Context, stage string, op func() error) error {
	for failures := 0; ; failures++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		wait := backoff(failures)
		if errors.Is(err, ErrBackpressure) { // waiting, not failing
			p.Logger.DebugContext(ctx, "stream: batch waits for backpressure", "stage", stage, "err", err, "backoff", wait)
		} else {
			p.Metrics.BatchFailures.WithLabelValues(stage).Inc()
			p.Logger.WarnContext(ctx, "stream: batch step failed; retrying", "stage", stage, "err", err, "attempt", failures+1, "backoff", wait)
		}
		if err := p.Clock.Sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// backoff is 100ms doubled per earlier failure, capped at 10s. Like the scheduler's ErrorBackoff,
// but local: the stream processor does not import the control plane.
func backoff(failures int) time.Duration {
	const base, ceiling = 100 * time.Millisecond, 10 * time.Second
	if failures >= 7 { // 100ms << 7 is past the ceiling
		return ceiling
	}
	return min(base<<failures, ceiling)
}
