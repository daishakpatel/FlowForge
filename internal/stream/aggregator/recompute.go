package aggregator

import (
	"context"
	"fmt"
	"time"

	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// Status is market_aggregates.status.
type Status string

// A window is open until its symbol's watermark (latest stored event time - allowed lateness)
// reaches its end, then final. Final is about on-time data only: a late tick within the max
// lateness still recomputes a final window, and it stays final.
const (
	StatusOpen  Status = "open"
	StatusFinal Status = "final"
)

// Row is one market_aggregates row.
type Row struct {
	Key
	Open, High, Low, Close decimal.Decimal
	Volume, VWAP           decimal.Decimal
	Count                  int
	MovingAvg              *decimal.Decimal // nil: not enough history
	Volatility             *float64         // nil: not enough history
	Anomaly                bool
	Status                 Status
	InputHash              string // domain.InputHash of the window's event ids
	Version                int64  // set by the store: 1, then + 1 per write
	LastUpdatedAt          time.Time
}

// SameComputed reports whether r and o hold the same computed values (everything but Version and
// LastUpdatedAt): the upsert's write guard.
func (r Row) SameComputed(o Row) bool {
	return r.Key == o.Key && r.Open.Equal(o.Open) && r.High.Equal(o.High) && r.Low.Equal(o.Low) &&
		r.Close.Equal(o.Close) && r.Volume.Equal(o.Volume) && r.VWAP.Equal(o.VWAP) && r.Count == o.Count &&
		eqDecimal(r.MovingAvg, o.MovingAvg) && eqFloat(r.Volatility, o.Volatility) && r.Anomaly == o.Anomaly &&
		r.Status == o.Status && r.InputHash == o.InputHash
}

func eqDecimal(a, b *decimal.Decimal) bool {
	return (a == nil) == (b == nil) && (a == nil || a.Equal(*b))
}
func eqFloat(a, b *float64) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }

// Compute is a window's row from its stored ticks, its symbol's latest stored event time and the
// closes of the final windows before it (oldest first). It is pure: the same inputs give the same
// row, whatever order or how often the ticks arrived. ok is false for a window without ticks,
// which is never stored (event_count > 0).
func Compute(k Key, ticks []domain.Tick, latest time.Time, history []decimal.Decimal, allowed time.Duration, ind Indicators) (Row, bool, error) {
	st, err := domain.Aggregate(ticks, k.Window())
	if err != nil {
		return Row{}, false, err
	}
	if st.Count == 0 {
		return Row{}, false, nil
	}
	r := Row{
		Key: k, Open: st.Open, High: st.High, Low: st.Low, Close: st.Close, Volume: st.Volume, VWAP: st.VWAP,
		Count: st.Count, InputHash: st.InputHash, Status: StatusOpen,
	}
	if !k.End().After(domain.Watermark(latest, allowed)) {
		r.Status = StatusFinal
	}
	r.MovingAvg, r.Volatility, r.Anomaly = ind.withDefaults().apply(history, st.Close)
	return r, true, nil
}

// outcome is what recomputing one window did.
type outcome struct {
	row     Row
	written bool // the row changed and was stored
}

// recompute recomputes k from the store and upserts it if anything changed. When the change
// reaches the later windows' indicators (k becomes final, or its final close changes), those
// windows are marked dirty before the upsert: if the upsert then fails or the process stops, k is
// still dirty and the next attempt sees the same change and marks them again, so the cascade cannot
// be lost to a failure after the write.
func (a *Aggregator) recompute(ctx context.Context, k Key) (outcome, error) {
	ticks, err := a.Store.Ticks(ctx, k)
	if err != nil {
		return outcome{}, err
	}
	latest, err := a.Store.LatestTick(ctx, k.Symbol)
	if err != nil {
		return outcome{}, err
	}
	history, err := a.Store.PreviousFinalCloses(ctx, k, a.cfg.Indicators.historyLen())
	if err != nil {
		return outcome{}, err
	}
	row, ok, err := Compute(k, ticks, latest, history, a.cfg.AllowedLateness, a.cfg.Indicators)
	if err != nil || !ok {
		return outcome{}, err // no ticks (none yet, or dropped by retention): nothing to store
	}
	old, existed, err := a.Store.Get(ctx, k)
	if err != nil {
		return outcome{}, err
	}
	// The windows after this one read final closes only.
	if row.Status == StatusFinal && (!existed || old.Status != StatusFinal || !old.Close.Equal(row.Close)) {
		if err := a.cascade(ctx, k); err != nil {
			return outcome{}, err
		}
	}
	row.LastUpdatedAt = a.Clock.Now()
	version, written, err := a.Store.Upsert(ctx, row)
	if err != nil {
		return outcome{}, fmt.Errorf("upsert %v: %w", k, err)
	}
	row.Version = version
	return outcome{row: row, written: written}, nil
}

// cascade marks the stored windows after k whose indicators read k's close dirty: CascadeDepth of
// them, or more if the configured indicators read a longer history.
func (a *Aggregator) cascade(ctx context.Context, k Key) error {
	later, err := a.Store.Later(ctx, k, max(CascadeDepth, a.cfg.Indicators.historyLen()+1))
	if err != nil {
		return err
	}
	if err := a.Store.MarkDirty(ctx, later); err != nil {
		return err
	}
	a.Metrics.CascadeOut.Add(float64(len(later)))
	return nil
}
