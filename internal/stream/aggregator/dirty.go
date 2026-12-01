package aggregator

import (
	"context"
	"fmt"
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

// ErrBacklogFull is MarkDirty's answer while the dirty set holds MaxDirty windows or more. The
// processor retries its batch (uncommitted) until a cycle drains the set: that is the backpressure
// (05.06 adds pausing the fetch on Backlog). It wraps processor.ErrBackpressure, so the processor
// does not count the wait as a failure.
var ErrBacklogFull = fmt.Errorf("aggregator: dirty set full: %w", processor.ErrBackpressure)

// Key names one window of one symbol: a market_aggregates primary key. Start is in UTC.
type Key struct {
	Symbol string
	Size   domain.WindowSize
	Start  time.Time
}

// KeyOf returns w's key for symbol.
func KeyOf(symbol string, w domain.Window) Key {
	return Key{Symbol: symbol, Size: w.Size, Start: w.Start.UTC()}
}

// Window returns k's window.
func (k Key) Window() domain.Window { return domain.Window{Start: k.Start, Size: k.Size} }

// End returns the end of k's window.
func (k Key) End() time.Time { return k.Window().End() }

// Mark is a dirty window and the generation of its latest mark.
type Mark struct {
	Key
	Generation int64
}

// MarkDirty adds ws to the dirty set (processor.WindowSink). It is durable when it returns, so the
// processor may commit the batch's offsets: a crash cannot lose the recompute. It is idempotent.
func (a *Aggregator) MarkDirty(ctx context.Context, ws []processor.DirtyWindow) error {
	if len(ws) == 0 {
		return nil
	}
	if !a.seeded.Load() { // the first call after a start: the stored set may already be full
		if err := a.count(ctx); err != nil {
			return err
		}
	}
	if a.Backlog() >= a.cfg.MaxDirty {
		return ErrBacklogFull
	}
	keys := make([]Key, 0, len(ws))
	seen := make(map[Key]bool, len(ws))
	for _, w := range ws {
		if k := KeyOf(w.Symbol, w.Window); !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	if err := a.Store.MarkDirty(ctx, keys); err != nil {
		return err
	}
	a.added.Add(int64(len(keys))) // an over-estimate until the next count
	a.Metrics.Marked.Add(float64(len(keys)))
	return nil
}

// Backlog returns the dirty set's size as of the last cycle plus the marks since (an estimate
// that may over-count re-marked windows), for backpressure (05.06).
func (a *Aggregator) Backlog() int { return int(a.counted.Load() + a.added.Load()) }
