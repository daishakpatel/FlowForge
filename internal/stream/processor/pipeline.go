package processor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// ErrBackpressure means "wait", not "broken", when a step's error wraps it: the batch is retried as
// usual, but the wait is not logged or counted as a failure (aggregator.ErrBacklogFull wraps it).
var ErrBackpressure = errors.New("backpressure")

// Consumer is the part of *kafka.Consumer (kafka.NewStreamConsumer) the pipeline uses.
type Consumer interface {
	Poll(ctx context.Context, maxRecords int) ([]*kgo.Record, error)
	CommitOffsets(ctx context.Context, next map[int32]int64) error
	PauseFetch()
	ResumeFetch()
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

// Config is the pipeline's behaviour (config.Processor supplies it). Zero stage settings take the
// defaults in withDefaults.
type Config struct {
	Group, Topic, InvalidTopic   string
	BatchSize                    int           // records per poll (FF_STREAM_BATCH_SIZE)
	BatchMaxWait                 time.Duration // longest wait for a poll (FF_STREAM_BATCH_MAX_WAIT)
	AllowedLateness, MaxLateness time.Duration
	KeepRaw                      bool
	QueueDepth                   int           // batches each stage worker's queue holds (FF_STREAM_QUEUE_DEPTH)
	DecodeWorkers                int           // FF_STREAM_DECODE_WORKERS
	PersistWorkers               int           // FF_STREAM_PERSIST_WORKERS; at most the DB pool's connections
	CommitInterval               time.Duration // at most one commit per interval; 0 (tests only: the config requires > 0) after every batch
	ShutdownTimeout              time.Duration // the drain's bound on shutdown and on a revoke (FF_SHUTDOWN_TIMEOUT)
	BacklogMax                   int           // fetch pauses while Deps.Backlog() reaches this; 0 ignores the backlog
	// Replay (05.07) judges the time-relative checks (future_timestamp, too_old) at each record's
	// timestamp, when it was produced, instead of the clock. That is the live decision when the live
	// run kept up; a tick live consumed too late to be valid (too_old) may be valid in a replay.
	Replay bool
	// Keep, when set, skips valid ticks it rejects (a replay's symbol and time filter, 05.07): not
	// stored, not sent to the DLQ, no window marked, but their offsets are committed.
	Keep func(domain.Tick) bool
}

func (c Config) withDefaults() Config {
	if c.QueueDepth <= 0 {
		c.QueueDepth = 4
	}
	if c.DecodeWorkers <= 0 {
		c.DecodeWorkers = 2
	}
	if c.PersistWorkers <= 0 {
		c.PersistWorkers = 4
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 30 * time.Second
	}
	return c
}

// Deps are the pipeline's collaborators. Sink, Backlog and Logger are optional.
type Deps struct {
	DLQ      Publisher
	Store    Store
	Sink     WindowSink
	Backlog  func() int // the sink's backlog (aggregator.Backlog), for backpressure
	Registry *events.Registry
	Clock    clock.Clock
	Metrics  *Metrics
	Logger   *slog.Logger
}

// Pipeline consumes, validates and stores ticks in bounded stages (FR-KAFKA-06/07/11/12; task
// 05.06): docs/architecture/stream-backpressure.md. It is the stream consumer's
// kafka.Rebalancer (rebalance.go).
type Pipeline struct {
	cfg Config
	Deps
	acks *ackTracker

	// commitMu serializes commits: the batched commits of the workers and the synchronous ones of
	// a revoke and of shutdown. Held during a revoke's commit, it keeps a stale snapshot of a
	// revoked partition from being committed after the revoke (which could move the next owner's
	// offset backwards).
	commitMu   sync.Mutex
	cons       Consumer  // under commitMu; set by Run
	lastCommit time.Time // under commitMu

	paused         bool         // fetch goroutine only
	dbFailingSince atomic.Int64 // unix nanos of the first DB failure of the current streak; 0 when healthy
	fatalMu        sync.Mutex
	fatal          error // a bug that stopped the pipeline (under fatalMu)
}

// New returns a pipeline; Run starts it.
func New(cfg Config, d Deps) *Pipeline {
	if d.Sink == nil {
		d.Sink = noSink{}
	}
	if d.Logger == nil {
		d.Logger = slog.New(slog.DiscardHandler)
	}
	return &Pipeline{cfg: cfg.withDefaults(), Deps: d, acks: newAckTracker()}
}

// batch is what one unit decided: computed once, so every retry of its side effects is the same.
type batch struct {
	dlq    []*kgo.Record
	rows   []Row
	states []PartitionState
	dirty  []DirtyWindow

	dlqReasons map[domain.Reason]int
	late       int // stored late (recompute)
}

// handle makes one unit durable: DLQ records, then ticks and ingest state, then dirty windows.
// Every step is retried until it succeeds or ctx ends; it returns ctx's error, or a bug's.
func (p *Pipeline) handle(ctx context.Context, u *unit) error {
	var states map[int32]PartitionState
	if err := p.retry(ctx, stageDB, func() (err error) {
		states, err = p.Store.States(ctx)
		return err
	}); err != nil {
		return err
	}
	b, err := p.plan(u, newWatermarks(states))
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
	return nil
}

// plan classifies a decoded unit (one partition, offset order) against the partition's stored
// state.
func (p *Pipeline) plan(u *unit, marks watermarks) (batch, error) {
	b := batch{dlqReasons: map[domain.Reason]int{}}
	st := PartitionState{Partition: u.tk.partition}
	seen := map[DirtyWindow]bool{}
	for i, r := range u.recs {
		st.LastOffset = max(st.LastOffset, r.Offset)
		t, reason, detail := u.dec[i].tick, u.dec[i].reason, u.dec[i].detail
		valid := reason == domain.ReasonNone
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
		if valid && p.cfg.Keep != nil && !p.cfg.Keep(t) {
			// Filtered out: not stored, DLQ'd or marked, but it moves the watermark as it did live,
			// so the kept ticks are judged as live judged them. Its offset counts in st.LastOffset.
			if reason == domain.ReasonNone {
				marks.observe(r.Partition, t.EventTime)
				if t.EventTime.After(st.MaxEventTime) {
					st.MaxEventTime = t.EventTime
				}
			}
			continue
		}
		if reason != domain.ReasonNone {
			d, err := dlqRecord(p.Registry, p.cfg.InvalidTopic, r, reason, detail, u.now)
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
	b.states = []PartitionState{st}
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
// returns an error only when ctx ends. DB failures also feed readiness (Ready).
func (p *Pipeline) retry(ctx context.Context, stage string, op func() error) error {
	for failures := 0; ; failures++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			if stage == stageDB {
				p.dbFailingSince.Store(0)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		wait := backoff(failures)
		if errors.Is(err, ErrBackpressure) { // waiting, not failing
			p.Logger.DebugContext(ctx, "stream: batch waits for backpressure", "stage", stage, "err", err, "backoff", wait)
		} else {
			if stage == stageDB {
				p.dbFailingSince.CompareAndSwap(0, p.Clock.Now().UnixNano())
			}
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
