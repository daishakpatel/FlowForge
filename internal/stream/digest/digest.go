// Package digest fingerprints market-data aggregates (task 05.10): a SHA-256 over the 1m and 5m
// windows of a batch of ticks, computed either from the ticks themselves (FromTicks: what the
// pipeline should produce) or from market_aggregates (Read: what it stored). Equal digests mean
// the pipeline converged to the expected windows; the e2e test and the streaming fault suite
// compare them, and testdata/golden pins the canonical batch's.
//
// Windows are placed relative to a base time (Row.Offset), so the same seeded batch gives the
// same digest whenever it is generated (ticks older than domain.MaxTickAge are rejected, so a
// batch cannot use fixed times). The indicators and bookkeeping columns are left out: only the
// OHLCV, VWAP and tick count are fingerprinted.
package digest

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// Row is one window as the digest sees it.
type Row struct {
	Symbol                         string
	Size                           domain.WindowSize
	Offset                         time.Duration // window start − base
	Open, High, Low, Close, Volume decimal.Decimal
	VWAP                           decimal.Decimal
	Count                          int
}

// FromTicks aggregates ticks into their 1m and 5m windows, placed relative to base, as the
// pipeline would: a tick whose event id was already seen is a duplicate and counts once.
func FromTicks(ticks []domain.Tick, base time.Time) ([]Row, error) {
	type key struct {
		sym string
		w   domain.Window
	}
	seen := map[string]bool{}
	groups := map[key][]domain.Tick{}
	for _, t := range ticks {
		if seen[t.EventID] {
			continue
		}
		seen[t.EventID] = true
		for _, size := range domain.WindowSizes() {
			w, err := domain.WindowFor(t.EventTime, size)
			if err != nil {
				return nil, fmt.Errorf("digest: %w", err)
			}
			groups[key{t.Symbol, w}] = append(groups[key{t.Symbol, w}], t)
		}
	}
	rows := make([]Row, 0, len(groups))
	for k, ts := range groups {
		s, err := domain.Aggregate(ts, k.w)
		if err != nil {
			return nil, fmt.Errorf("digest: %w", err)
		}
		rows = append(rows, Row{Symbol: k.sym, Size: k.w.Size, Offset: k.w.Start.Sub(base), Open: s.Open, High: s.High,
			Low: s.Low, Close: s.Close, Volume: s.Volume, VWAP: s.VWAP, Count: s.Count})
	}
	return rows, nil
}

// MaxRows bounds Read: 50 symbols × a day of 1m and 5m windows.
const MaxRows = 50 * 24 * (60 + 12)

// Read returns the stored 1m and 5m windows of symbols starting in [from, to), placed relative
// to base. More than MaxRows windows is an error, never a silently partial digest.
func Read(ctx context.Context, db mdsqlc.DBTX, symbols []string, from, to, base time.Time) ([]Row, error) {
	ws, err := mdsqlc.New(db).DigestWindows(ctx, mdsqlc.DigestWindowsParams{Symbols: symbols,
		FromTime: pgtype.Timestamptz{Time: from, Valid: true}, ToTime: pgtype.Timestamptz{Time: to, Valid: true}, Lim: MaxRows + 1})
	if err != nil {
		return nil, fmt.Errorf("digest: read windows: %w", err)
	}
	if len(ws) > MaxRows {
		return nil, fmt.Errorf("digest: more than %d windows in [%s, %s)", MaxRows, from, to)
	}
	rows := make([]Row, len(ws))
	for i, w := range ws {
		r := Row{Symbol: w.Symbol, Size: domain.WindowSize(w.WindowSize), Offset: w.WindowStart.Time.Sub(base), Count: int(w.EventCount)}
		for _, f := range []struct {
			dst *decimal.Decimal
			src pgtype.Numeric
		}{{&r.Open, w.Open}, {&r.High, w.High}, {&r.Low, w.Low}, {&r.Close, w.Close}, {&r.Volume, w.Volume}, {&r.VWAP, w.Vwap}} {
			if *f.dst, err = toDecimal(f.src); err != nil {
				return nil, fmt.Errorf("digest: %s %s: %w", w.Symbol, w.WindowStart.Time, err)
			}
		}
		rows[i] = r
	}
	return rows, nil
}

func toDecimal(n pgtype.Numeric) (decimal.Decimal, error) {
	v, err := n.Value()
	if err != nil {
		return decimal.Decimal{}, err
	}
	s, ok := v.(string)
	if !ok {
		return decimal.Decimal{}, fmt.Errorf("numeric %v is not a number", v)
	}
	return decimal.NewFromString(s)
}

// Sum is the digest of rows: SHA-256, hex, over one canonical line per row in (symbol, size,
// offset) order. Decimals are written without trailing zeros, so 7.50 and 7.5 are the same.
func Sum(rows []Row) string {
	sorted := slices.Clone(rows)
	slices.SortFunc(sorted, func(a, b Row) int {
		return cmp.Or(cmp.Compare(a.Symbol, b.Symbol), cmp.Compare(a.Size, b.Size), cmp.Compare(a.Offset, b.Offset))
	})
	h := sha256.New()
	for _, r := range sorted {
		_, _ = fmt.Fprintf(h, "%s|%s|%d|%s|%s|%s|%s|%s|%s|%d\n", r.Symbol, r.Size, int64(r.Offset/time.Second), // hash.Hash never fails
			r.Open.String(), r.High.String(), r.Low.String(), r.Close.String(), r.Volume.String(), r.VWAP.String(), r.Count)
	}
	return hex.EncodeToString(h.Sum(nil))
}
