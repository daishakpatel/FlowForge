package aggregator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// Store is the aggregator's storage: the dirty set, the stored ticks and market_aggregates.
// Every method is safe for concurrent use.
type Store interface {
	MarkDirty(ctx context.Context, keys []Key) error // keys distinct
	Dirty(ctx context.Context, limit int) ([]Mark, error)
	ClearDirty(ctx context.Context, marks []Mark) error // only marks whose generation still matches
	CountDirty(ctx context.Context, upTo int) (int, error)
	// Finalizable returns open windows whose symbol's latest stored tick is allowed past their end.
	Finalizable(ctx context.Context, allowed time.Duration, limit int) ([]Key, error)
	Ticks(ctx context.Context, k Key) ([]domain.Tick, error)
	LatestTick(ctx context.Context, symbol string) (time.Time, error) // zero without ticks
	Get(ctx context.Context, k Key) (Row, bool, error)
	PreviousFinalCloses(ctx context.Context, k Key, n int) ([]decimal.Decimal, error) // oldest first
	// Upsert stores r unless the stored row has the same computed values; it returns the new
	// version and whether it wrote.
	Upsert(ctx context.Context, r Row) (version int64, written bool, err error)
	Later(ctx context.Context, k Key, n int) ([]Key, error) // the next n stored windows
}

// MaxWindowTicks bounds the ticks one window recompute loads (memory); a window holding more is
// an error, not a silent truncation.
const MaxWindowTicks = 200_000

// PGStore is the TimescaleDB Store.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore returns a Store on pool's marketdata database.
func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }

func ts(t time.Time) pgtype.Timestamptz { return pgtype.Timestamptz{Time: t, Valid: true} }

func columns(keys []Key) (symbols, sizes []string, starts []pgtype.Timestamptz) {
	for _, k := range keys {
		symbols, sizes, starts = append(symbols, k.Symbol), append(sizes, string(k.Size)), append(starts, ts(k.Start))
	}
	return symbols, sizes, starts
}

// MarkDirty implements Store.
func (s *PGStore) MarkDirty(ctx context.Context, keys []Key) error {
	if len(keys) == 0 {
		return nil
	}
	sym, size, start := columns(keys)
	if err := mdsqlc.New(s.pool).MarkDirty(ctx, mdsqlc.MarkDirtyParams{Symbols: sym, WindowSizes: size, WindowStarts: start}); err != nil {
		return fmt.Errorf("mark %d windows dirty: %w", len(keys), err)
	}
	return nil
}

func key(symbol, size string, start pgtype.Timestamptz) (Key, error) {
	sz, err := domain.ParseWindowSize(size)
	if err != nil {
		return Key{}, err
	}
	return Key{Symbol: symbol, Size: sz, Start: start.Time.UTC()}, nil
}

// Dirty implements Store.
func (s *PGStore) Dirty(ctx context.Context, limit int) ([]Mark, error) {
	rows, err := mdsqlc.New(s.pool).ListDirty(ctx, int32(min(limit, 1<<30))) // #nosec G115 -- clamped
	if err != nil {
		return nil, fmt.Errorf("list dirty windows: %w", err)
	}
	out := make([]Mark, 0, len(rows))
	for _, r := range rows {
		k, err := key(r.Symbol, r.WindowSize, r.WindowStart)
		if err != nil {
			return nil, err
		}
		out = append(out, Mark{Key: k, Generation: r.Generation})
	}
	return out, nil
}

// ClearDirty implements Store.
func (s *PGStore) ClearDirty(ctx context.Context, marks []Mark) error {
	if len(marks) == 0 {
		return nil
	}
	keys := make([]Key, len(marks))
	gens := make([]int64, len(marks))
	for i, m := range marks {
		keys[i], gens[i] = m.Key, m.Generation
	}
	sym, size, start := columns(keys)
	if _, err := mdsqlc.New(s.pool).ClearDirty(ctx, mdsqlc.ClearDirtyParams{Symbols: sym, WindowSizes: size, WindowStarts: start, Generations: gens}); err != nil {
		return fmt.Errorf("clear %d dirty marks: %w", len(marks), err)
	}
	return nil
}

// CountDirty implements Store.
func (s *PGStore) CountDirty(ctx context.Context, upTo int) (int, error) {
	n, err := mdsqlc.New(s.pool).CountDirty(ctx, int32(min(upTo, 1<<30))) // #nosec G115 -- clamped
	if err != nil {
		return 0, fmt.Errorf("count dirty windows: %w", err)
	}
	return int(n), nil
}

// Finalizable implements Store.
func (s *PGStore) Finalizable(ctx context.Context, allowed time.Duration, limit int) ([]Key, error) {
	rows, err := mdsqlc.New(s.pool).FinalizableWindows(ctx, mdsqlc.FinalizableWindowsParams{
		AllowedLatenessSeconds: allowed.Seconds(), MaxRows: int32(min(limit, 1<<30)), // #nosec G115 -- clamped
	})
	if err != nil {
		return nil, fmt.Errorf("list finalizable windows: %w", err)
	}
	out := make([]Key, 0, len(rows))
	for _, r := range rows {
		k, err := key(r.Symbol, r.WindowSize, r.WindowStart)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, nil
}

// Ticks implements Store.
func (s *PGStore) Ticks(ctx context.Context, k Key) ([]domain.Tick, error) {
	rows, err := mdsqlc.New(s.pool).WindowTicks(ctx, mdsqlc.WindowTicksParams{
		Symbol: k.Symbol, WindowStart: ts(k.Start), WindowEnd: ts(k.End()), MaxTicks: MaxWindowTicks + 1,
	})
	if err != nil {
		return nil, fmt.Errorf("read the ticks of %v: %w", k, err)
	}
	if len(rows) > MaxWindowTicks {
		return nil, fmt.Errorf("window %v holds more than %d ticks, the limit", k, MaxWindowTicks)
	}
	out := make([]domain.Tick, len(rows))
	for i, r := range rows {
		price, err := decimalOf(r.Price)
		if err != nil {
			return nil, err
		}
		size, err := decimalOf(r.Size)
		if err != nil {
			return nil, err
		}
		out[i] = domain.Tick{EventID: r.EventID, Symbol: k.Symbol, Price: price, Size: size, EventTime: r.EventTime.Time.UTC(), Source: r.Source, Seq: r.Sequence.Int64}
	}
	return out, nil
}

// LatestTick implements Store.
func (s *PGStore) LatestTick(ctx context.Context, symbol string) (time.Time, error) {
	t, err := mdsqlc.New(s.pool).LatestTickTime(ctx, symbol)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return time.Time{}, nil
	case err != nil:
		return time.Time{}, fmt.Errorf("read the latest tick of %s: %w", symbol, err)
	}
	return t.Time.UTC(), nil
}

// Get implements Store.
func (s *PGStore) Get(ctx context.Context, k Key) (Row, bool, error) {
	a, err := mdsqlc.New(s.pool).GetAggregate(ctx, mdsqlc.GetAggregateParams{Symbol: k.Symbol, WindowSize: string(k.Size), WindowStart: ts(k.Start)})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return Row{}, false, nil
	case err != nil:
		return Row{}, false, fmt.Errorf("read aggregate %v: %w", k, err)
	}
	r := Row{Key: k, Count: int(a.EventCount), Anomaly: a.Anomaly, Status: Status(a.Status), Version: a.Version,
		InputHash: a.InputHash, LastUpdatedAt: a.LastUpdatedAt.Time.UTC()}
	for _, f := range []struct {
		dst *decimal.Decimal
		src pgtype.Numeric
	}{{&r.Open, a.Open}, {&r.High, a.High}, {&r.Low, a.Low}, {&r.Close, a.Close}, {&r.Volume, a.Volume}, {&r.VWAP, a.Vwap}} {
		if *f.dst, err = decimalOf(f.src); err != nil {
			return Row{}, false, err
		}
	}
	if a.MovingAvg.Valid {
		ma, err := decimalOf(a.MovingAvg)
		if err != nil {
			return Row{}, false, err
		}
		r.MovingAvg = &ma
	}
	if a.Volatility.Valid {
		v := a.Volatility.Float64
		r.Volatility = &v
	}
	return r, true, nil
}

// PreviousFinalCloses implements Store.
func (s *PGStore) PreviousFinalCloses(ctx context.Context, k Key, n int) ([]decimal.Decimal, error) {
	rows, err := mdsqlc.New(s.pool).PreviousFinalCloses(ctx, mdsqlc.PreviousFinalClosesParams{
		Symbol: k.Symbol, WindowSize: string(k.Size), WindowStart: ts(k.Start), N: int32(min(n, 1<<20)), // #nosec G115 -- clamped
	})
	if err != nil {
		return nil, fmt.Errorf("read the closes before %v: %w", k, err)
	}
	out := make([]decimal.Decimal, len(rows))
	for i, c := range rows {
		if out[i], err = decimalOf(c); err != nil {
			return nil, err
		}
	}
	slices.Reverse(out) // newest first from the query; oldest first here
	return out, nil
}

// Upsert implements Store.
func (s *PGStore) Upsert(ctx context.Context, r Row) (int64, bool, error) {
	p := mdsqlc.UpsertAggregateParams{
		Symbol: r.Symbol, WindowSize: string(r.Size), WindowStart: ts(r.Start), EventCount: int32(min(r.Count, 1<<30)), // #nosec G115 -- a window's tick count is bounded by MaxWindowTicks
		Anomaly: r.Anomaly, Status: string(r.Status), InputHash: r.InputHash, LastUpdatedAt: ts(r.LastUpdatedAt),
	}
	var err error
	for _, f := range []struct {
		dst *pgtype.Numeric
		src decimal.Decimal
	}{{&p.Open, r.Open}, {&p.High, r.High}, {&p.Low, r.Low}, {&p.Close, r.Close}, {&p.Volume, r.Volume}, {&p.Vwap, r.VWAP}} {
		if *f.dst, err = numericOf(f.src); err != nil {
			return 0, false, err
		}
	}
	if r.MovingAvg != nil {
		if p.MovingAvg, err = numericOf(*r.MovingAvg); err != nil {
			return 0, false, err
		}
	}
	if r.Volatility != nil {
		p.Volatility = pgtype.Float8{Float64: *r.Volatility, Valid: true}
	}
	version, err := mdsqlc.New(s.pool).UpsertAggregate(ctx, p)
	switch {
	case errors.Is(err, pgx.ErrNoRows): // the guard: nothing differed
		return 0, false, nil
	case err != nil:
		return 0, false, err
	}
	return version, true, nil
}

// Later implements Store.
func (s *PGStore) Later(ctx context.Context, k Key, n int) ([]Key, error) {
	starts, err := mdsqlc.New(s.pool).LaterWindows(ctx, mdsqlc.LaterWindowsParams{
		Symbol: k.Symbol, WindowSize: string(k.Size), WindowStart: ts(k.Start), N: int32(min(n, 1<<20)), // #nosec G115 -- clamped
	})
	if err != nil {
		return nil, fmt.Errorf("read the windows after %v: %w", k, err)
	}
	out := make([]Key, len(starts))
	for i, st := range starts {
		out[i] = Key{Symbol: k.Symbol, Size: k.Size, Start: st.Time.UTC()}
	}
	return out, nil
}

func decimalOf(n pgtype.Numeric) (decimal.Decimal, error) {
	if !n.Valid || n.NaN || n.InfinityModifier != pgtype.Finite || n.Int == nil {
		return decimal.Decimal{}, fmt.Errorf("numeric %+v is not a finite value", n)
	}
	return decimal.NewFromBigInt(n.Int, n.Exp), nil
}

func numericOf(d decimal.Decimal) (pgtype.Numeric, error) {
	var n pgtype.Numeric
	if err := n.Scan(d.String()); err != nil {
		return n, fmt.Errorf("decimal %s to numeric: %w", d, err)
	}
	return n, nil
}
