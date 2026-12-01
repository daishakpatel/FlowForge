// Package aggregator turns stored ticks into 1m and 5m window aggregates (task 05.05,
// FR-KAFKA-08/09/10, ADR-011). Windows are recomputed from the stored ticks, never updated
// incrementally, so duplicates, out-of-order and late ticks and replays all converge to the same
// rows. The processor marks the windows a batch touched dirty (a durable set, before it commits
// offsets); the aggregator recomputes dirty windows every ProvisionalInterval, finalizes windows
// its symbol's watermark has passed, writes a row only when something computed changed, and
// publishes written rows to market.aggregates. Design: docs/architecture/stream-aggregation.md.
package aggregator

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// Config is the aggregator's behaviour.
type Config struct {
	ProvisionalInterval time.Duration // how often dirty windows are recomputed (FF_STREAM_PROVISIONAL_INTERVAL)
	AllowedLateness     time.Duration // a window is final once its symbol's latest tick is this past its end
	MaxDirty            int           // MarkDirty fails with ErrBacklogFull from this many dirty windows
	CycleLimit          int           // windows read per cycle from each source (default 1000)
	Indicators          Indicators
}

// Deps are the aggregator's collaborators. Publisher and Logger are optional.
type Deps struct {
	Store     Store
	Publisher Publisher
	Registry  *events.Registry
	Clock     clock.Clock
	Metrics   *Metrics
	Logger    *slog.Logger
}

// Aggregator recomputes dirty windows. MarkDirty (from the processor) and Run (its own goroutine)
// may run concurrently; several aggregators on one database are safe (they may repeat each
// other's work, never corrupt it: a recompute is a pure function of the stored ticks).
type Aggregator struct {
	cfg Config
	Deps
	// Backlog = counted (the dirty set at the last count) + added (marks since). added is reset
	// just before a count, so marks racing the count are counted twice: an over-estimate, the safe
	// side for backpressure. counted is unknown until seeded (the table survives restarts).
	counted, added atomic.Int64
	seeded         atomic.Bool
}

// New returns an aggregator; Run starts its loop.
func New(cfg Config, d Deps) *Aggregator {
	if cfg.CycleLimit <= 0 {
		cfg.CycleLimit = 1000
	}
	cfg.Indicators = cfg.Indicators.withDefaults()
	if d.Logger == nil {
		d.Logger = slog.New(slog.DiscardHandler)
	}
	return &Aggregator{cfg: cfg, Deps: d}
}

// Run runs cycles until ctx ends, then returns nil: at once while a cycle hits CycleLimit (a
// backlog), otherwise every ProvisionalInterval. A failed cycle is logged and retried next
// interval; its marks stay dirty.
func (a *Aggregator) Run(ctx context.Context) error {
	for {
		res, err := a.Cycle(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			a.Metrics.Cycles.WithLabelValues("error").Inc()
			a.Logger.WarnContext(ctx, "aggregator: cycle failed; retrying next interval", "err", err)
		} else {
			a.Metrics.Cycles.WithLabelValues("ok").Inc()
			if res.More {
				continue
			}
		}
		if a.Clock.Sleep(ctx, a.cfg.ProvisionalInterval) != nil {
			return nil
		}
	}
}

// CycleResult is what one cycle did.
type CycleResult struct {
	Recomputed int  // windows recomputed
	Written    int  // of those, rows that changed
	More       bool // a source hit CycleLimit: more work is waiting
}

// Cycle recomputes every dirty window (up to CycleLimit) and every open window its symbol's
// watermark has passed, in (symbol, size, start) order so a window sees the earlier windows'
// new closes; marks the later windows of a changed final close dirty (the cascade, at most
// CascadeDepth); clears the marks it handled unless they were marked again meanwhile; then
// publishes the written rows. On error the uncleared marks stay for the next cycle.
func (a *Aggregator) Cycle(ctx context.Context) (CycleResult, error) {
	var res CycleResult
	marks, err := a.Store.Dirty(ctx, a.cfg.CycleLimit)
	if err != nil {
		return res, err
	}
	finals, err := a.Store.Finalizable(ctx, a.cfg.AllowedLateness, a.cfg.CycleLimit)
	if err != nil {
		return res, err
	}
	res.More = len(marks) >= a.cfg.CycleLimit || len(finals) >= a.cfg.CycleLimit
	keys := make([]Key, 0, len(marks)+len(finals))
	for _, m := range marks {
		keys = append(keys, m.Key)
	}
	keys = append(keys, finals...)
	slices.SortFunc(keys, func(x, y Key) int {
		return cmp.Or(strings.Compare(x.Symbol, y.Symbol), strings.Compare(string(x.Size), string(y.Size)), x.Start.Compare(y.Start))
	})
	keys = slices.Compact(keys)

	var written []Row
	// What was committed is published even when the cycle stops early: those rows will not change
	// again, so this is their only event. Hence a context that a shutdown does not cancel.
	defer func() {
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), publishTimeout)
		defer cancel()
		a.publish(pctx, written)
	}()
	failed := map[Key]bool{}
	for _, k := range keys {
		start := a.Clock.Now()
		o, err := a.recompute(ctx, k)
		if err != nil {
			if ctx.Err() != nil {
				return res, ctx.Err() // stopping: the marks stay for the next run
			}
			// One window must not stop the others (or, through the backlog, ingest): it keeps its
			// mark and is retried next cycle.
			failed[k] = true
			a.Metrics.Written.WithLabelValues("error").Inc()
			a.Logger.WarnContext(ctx, "aggregator: window recompute failed; retrying next cycle",
				"symbol", k.Symbol, "window_size", k.Size, "window_start", k.Start, "err", err)
			continue
		}
		a.Metrics.Recompute.Observe(a.Clock.Now().Sub(start).Seconds())
		res.Recomputed++
		switch {
		case o.written:
			res.Written++
			written = append(written, o.row)
			a.Metrics.Written.WithLabelValues(string(o.row.Status)).Inc()
		default:
			a.Metrics.Written.WithLabelValues("unchanged").Inc()
		}
	}
	done := make([]Mark, 0, len(marks))
	for _, m := range marks {
		if !failed[m.Key] {
			done = append(done, m)
		}
	}
	if err := a.Store.ClearDirty(ctx, done); err != nil {
		return res, err
	}
	return res, a.count(ctx)
}

// publishTimeout bounds a cycle's publish, which may run after a shutdown began.
const publishTimeout = 10 * time.Second

// count refreshes the backlog from the stored dirty set.
func (a *Aggregator) count(ctx context.Context) error {
	a.added.Store(0)
	n, err := a.Store.CountDirty(ctx, a.cfg.MaxDirty+1)
	if err != nil {
		return err
	}
	a.counted.Store(int64(n))
	a.seeded.Store(true)
	a.Metrics.DirtySize.Set(float64(n))
	return nil
}
