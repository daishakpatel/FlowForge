package quality

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
)

// Load bounds: windows read at most (50 symbols × 7 days of 1m windows), and how far back a
// symbol's latest tick is looked for.
const (
	maxWindows     = maxSymbols * 7 * 24 * 60
	latestLookback = 24 * time.Hour
)

// Load reads Check's inputs for s from TimescaleDB: the stored windows of its symbols and each
// symbol's latest tick (within 24 h before Now). Counts are not in the database; the caller sets
// them from the processor's /stats, or leaves them nil.
func Load(ctx context.Context, db mdsqlc.DBTX, s Spec) (Inputs, error) {
	if err := s.Validate(); err != nil {
		return Inputs{}, err
	}
	q := mdsqlc.New(db)
	rows, err := q.QualityWindows(ctx, mdsqlc.QualityWindowsParams{Symbols: s.Symbols, WindowSize: string(s.Size),
		FromTime: pgtype.Timestamptz{Time: s.From, Valid: true}, ToTime: pgtype.Timestamptz{Time: s.To, Valid: true}, Lim: maxWindows})
	if err != nil {
		return Inputs{}, fmt.Errorf("quality: read windows: %w", err)
	}
	in := Inputs{Windows: map[string][]Window{}, Latest: map[string]time.Time{}}
	for _, r := range rows {
		in.Windows[r.Symbol] = append(in.Windows[r.Symbol], Window{Start: r.WindowStart.Time.UTC(), Count: int(r.EventCount), Anomaly: r.Anomaly})
	}
	latest, err := q.LatestTicksOf(ctx, mdsqlc.LatestTicksOfParams{Symbols: s.Symbols, Since: pgtype.Timestamptz{Time: s.Now.Add(-latestLookback), Valid: true}})
	if err != nil {
		return Inputs{}, fmt.Errorf("quality: read latest ticks: %w", err)
	}
	for _, r := range latest {
		in.Latest[r.Symbol] = r.Latest.Time.UTC()
	}
	return in, nil
}
