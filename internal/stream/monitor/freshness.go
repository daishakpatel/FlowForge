package monitor

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
)

// Freshness bounds: ticks are looked for this far back (recent, uncompressed chunks), and at
// most this many symbols are read.
const (
	freshnessLookback = 24 * time.Hour
	maxSymbols        = 10_000
)

// SymbolFreshness is how old one symbol's latest tick is.
type SymbolFreshness struct {
	Symbol          string    `json:"symbol"`
	LatestEventTime time.Time `json:"latest_event_time"`
	Seconds         float64   `json:"freshness_seconds"`
}

// Freshness is now − max(event_time), overall and per symbol (stalest first). A symbol without
// a tick in the last 24 h is not listed; with none at all, the overall values are null.
type Freshness struct {
	LatestEventTime *time.Time        `json:"latest_event_time"`
	Seconds         *float64          `json:"freshness_seconds"`
	SymbolCount     int               `json:"symbol_count"`
	Symbols         []SymbolFreshness `json:"symbols"`
	FetchedAt       time.Time         `json:"fetched_at"`
}

// ReadFreshness reads each symbol's latest tick of the last 24 h.
func ReadFreshness(ctx context.Context, db mdsqlc.DBTX, now time.Time) (Freshness, error) {
	rows, err := mdsqlc.New(db).LatestTicks(ctx, mdsqlc.LatestTicksParams{
		Since: pgtype.Timestamptz{Time: now.Add(-freshnessLookback), Valid: true}, Lim: maxSymbols,
	})
	if err != nil {
		return Freshness{}, fmt.Errorf("freshness: %w", err)
	}
	return freshnessOf(rows, now), nil
}

func freshnessOf(rows []mdsqlc.LatestTicksRow, now time.Time) Freshness {
	f := Freshness{SymbolCount: len(rows), Symbols: make([]SymbolFreshness, 0, len(rows)), FetchedAt: now}
	for _, r := range rows {
		at := r.Latest.Time.UTC()
		f.Symbols = append(f.Symbols, SymbolFreshness{Symbol: r.Symbol, LatestEventTime: at, Seconds: max(0, now.Sub(at).Seconds())})
		if f.LatestEventTime == nil || at.After(*f.LatestEventTime) {
			f.LatestEventTime = &at
		}
	}
	if f.LatestEventTime != nil {
		s := max(0, now.Sub(*f.LatestEventTime).Seconds())
		f.Seconds = &s
	}
	slices.SortStableFunc(f.Symbols, func(a, b SymbolFreshness) int {
		return cmp.Or(cmp.Compare(b.Seconds, a.Seconds), cmp.Compare(a.Symbol, b.Symbol))
	})
	return f
}

// cached holds one value for ttl. Concurrent callers wait for one fetch; an error is not kept.
type cached[T any] struct {
	ttl time.Duration
	mu  sync.Mutex
	at  time.Time
	v   T
	ok  bool
}

func (c *cached[T]) get(ctx context.Context, now time.Time, fetch func(context.Context) (T, error)) (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ok && now.Sub(c.at) < c.ttl {
		return c.v, nil
	}
	v, err := fetch(ctx)
	if err != nil {
		return v, err
	}
	c.at, c.v, c.ok = now, v, true
	return v, nil
}
