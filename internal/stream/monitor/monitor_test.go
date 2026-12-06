package monitor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
)

func TestMain(m *testing.M) { tc.LeakCheck(m) }

var now = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

func TestLagOf(t *testing.T) {
	t.Parallel()
	l := lagOf("g", "market.ticks", map[int32]int64{0: 0, 1: 10, 2: 0}, map[int32]int64{0: 100, 1: 50, 2: 7},
		map[int32]int64{0: 90}, now)
	want := []PartitionLag{{Partition: 0, EndOffset: 100, Lag: 10}, {Partition: 1, EndOffset: 50, Lag: 40}, {Partition: 2, EndOffset: 7, Lag: 7}}
	if l.Total != 57 || len(l.Partitions) != 3 || !l.FetchedAt.Equal(now) {
		t.Fatalf("lag %+v", l)
	}
	for i, p := range l.Partitions {
		if p.Partition != want[i].Partition || p.EndOffset != want[i].EndOffset || p.Lag != want[i].Lag {
			t.Errorf("partition %d: %+v, want %+v", i, p, want[i])
		}
	}
	if c := l.Partitions[0].CommittedOffset; c == nil || *c != 90 || l.Partitions[1].CommittedOffset != nil {
		t.Errorf("committed offsets: %v, %v; want 90 and none (no commit: lag counts from the log start)", c, l.Partitions[1].CommittedOffset)
	}
}

func row(sym string, ago time.Duration) mdsqlc.LatestTicksRow {
	return mdsqlc.LatestTicksRow{Symbol: sym, Latest: pgtype.Timestamptz{Time: now.Add(-ago), Valid: true}}
}

func TestFreshnessOf(t *testing.T) {
	t.Parallel()
	f := freshnessOf([]mdsqlc.LatestTicksRow{row("OLD", time.Hour), row("MID", time.Minute), row("NEW", time.Second)}, now)
	if f.SymbolCount != 3 || f.Seconds == nil || *f.Seconds != 1 || !f.LatestEventTime.Equal(now.Add(-time.Second)) {
		t.Fatalf("overall freshness %+v; want 1 s, from NEW", f)
	}
	if f.Symbols[0].Symbol != "OLD" || f.Symbols[0].Seconds != 3600 || f.Symbols[2].Symbol != "NEW" {
		t.Errorf("symbols %+v; want stalest first", f.Symbols)
	}
	if e := freshnessOf(nil, now); e.Seconds != nil || e.LatestEventTime != nil || e.SymbolCount != 0 {
		t.Errorf("no ticks: %+v; want no overall freshness", e)
	}
}

func stats(inserted, dups, dlq int64, buckets ...uint64) processor.Stats {
	s := processor.Stats{Inserted: inserted, Duplicates: dups, DLQ: dlq}
	for i, c := range buckets {
		s.DBWrite.Buckets = append(s.DBWrite.Buckets, processor.Bucket{UpperBound: []float64{.01, .1, 1}[i], Count: c})
		s.DBWrite.Count = c
	}
	return s
}

// TestRatesAndP95 (05.09): rates and the DB-write p95 cover the interval between two samples,
// not the processor's lifetime.
func TestRatesAndP95(t *testing.T) {
	t.Parallel()
	prev, cur := stats(1000, 10, 0, 50, 90, 100), stats(1200, 30, 4, 50, 140, 200)
	r := rates(prev, cur, 4*time.Second)
	if r.InsertedPerSecond != 50 || r.DuplicatesPerSecond != 5 || r.DLQPerSecond != 1 || r.IntervalSeconds != 4 {
		t.Fatalf("rates %+v", r)
	}
	// 100 writes in the interval: none ≤ 10 ms, 50 ≤ 100 ms, 100 ≤ 1 s. The 95th is in (0.1, 1].
	p := p95(prev.DBWrite, cur.DBWrite)
	if p == nil || math.Abs(*p-0.91) > 1e-9 {
		t.Errorf("p95 %v; want 0.91 (linear within the 0.1-1 s bucket)", p)
	}
	if p95(cur.DBWrite, cur.DBWrite) != nil {
		t.Error("p95 of an interval with no writes must be unknown")
	}
	// A restart between samples that made more writes than before: the bucket deltas mix two lifetimes.
	if p := p95(stats(0, 0, 0, 0, 0, 100).DBWrite, stats(0, 0, 0, 150, 150, 150).DBWrite); p != nil {
		t.Errorf("p95 across a restart = %v; want unknown", *p)
	}
	if r := rates(cur, prev, time.Second); r.InsertedPerSecond != 0 {
		t.Errorf("a restarted processor (counters went down) gave %+v; want zero rates", r)
	}
}

// TestCache_ServesWithinTTLAndRetriesFailures: a value is reused for the TTL (it protects Kafka
// and the database); an error is not cached.
func TestCache_ServesWithinTTLAndRetriesFailures(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(now)
	c := &cached[int]{ttl: 2 * time.Second}
	calls := 0
	get := func(fail bool) (int, error) {
		return c.get(context.Background(), clk.Now(), func(context.Context) (int, error) {
			calls++
			if fail {
				return 0, errors.New("down")
			}
			return calls, nil
		})
	}
	if _, err := get(true); err == nil {
		t.Fatal("error lost")
	}
	v1, _ := get(false)
	clk.Advance(time.Second)
	v2, _ := get(false)
	clk.Advance(1100 * time.Millisecond)
	v3, _ := get(false)
	if v1 != 2 || v2 != 2 || v3 != 3 {
		t.Errorf("values %d %d %d; want a fresh read, the cached one, then a fresh one after the TTL", v1, v2, v3)
	}
}

// TestGauges_SymbolLabelOnlyForSmallUniverses (00E §11.1): per-symbol freshness series only while
// at most 50 symbols are seen; the overall freshness (symbol="all") is always there.
func TestGauges_SymbolLabelOnlyForSmallUniverses(t *testing.T) {
	t.Parallel()
	g, err := NewGauges(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	var rows []mdsqlc.LatestTicksRow
	for i := range 51 {
		rows = append(rows, row(fmt.Sprintf("S%02d", i), time.Duration(i)*time.Second))
	}
	lag := lagOf("g", "t", map[int32]int64{0: 0}, map[int32]int64{0: 9}, map[int32]int64{0: 4}, now)
	small := freshnessOf(rows[:3], now)
	g.Set(&lag, &small)
	if n := promtest.CollectAndCount(g.freshness); n != 4 || promtest.ToFloat64(g.lag.WithLabelValues("0")) != 5 {
		t.Fatalf("%d freshness series, lag %v; want 3 symbols + all, lag 5", n, promtest.ToFloat64(g.lag.WithLabelValues("0")))
	}
	large := freshnessOf(rows, now)
	g.Set(nil, &large)
	if n := promtest.CollectAndCount(g.freshness); n != 1 || promtest.ToFloat64(g.freshness.WithLabelValues("all")) != 0 {
		t.Errorf("%d freshness series for 51 symbols; want only symbol=all (0 s)", n)
	}
	if n := promtest.CollectAndCount(g.lag); n != 0 {
		t.Errorf("%d lag series after an unknown lag; want none (stale values are dropped)", n)
	}
}

// deadlineDB records whether each query had a deadline, then fails it.
type deadlineDB struct{ deadlines []bool }

func (d *deadlineDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errors.New("unused")
}

func (d *deadlineDB) Query(ctx context.Context, _ string, _ ...any) (pgx.Rows, error) {
	_, ok := ctx.Deadline()
	d.deadlines = append(d.deadlines, ok)
	return nil, errors.New("down")
}

func (d *deadlineDB) QueryRow(context.Context, string, ...any) pgx.Row { panic("unused") }

// TestService_DBReadsAreBounded: the OHLCV and Symbols reads carry a deadline, so a hung
// TimescaleDB answers 503 rather than holding the request and a pool connection.
func TestService_DBReadsAreBounded(t *testing.T) {
	t.Parallel()
	db := &deadlineDB{}
	s := NewService(Config{}, Deps{DB: db, Clock: clock.NewFake(now)})
	_, err1 := s.OHLCV(context.Background(), OHLCVQuery{Symbol: "ACME", Size: domain.Window1m, From: now.Add(-time.Hour), To: now, Limit: 10})
	_, err2 := s.Symbols(context.Background(), 10)
	if err1 == nil || err2 == nil || len(db.deadlines) != 2 || !db.deadlines[0] || !db.deadlines[1] {
		t.Errorf("errors %v, %v; deadlines %v; want both reads failed, each with a deadline", err1, err2, db.deadlines)
	}
}

// TestGauges_RunGivesEachReadItsOwnDeadline: a lag read that uses up its whole deadline (Kafka
// unreachable) must not take the freshness read down with it.
func TestGauges_RunGivesEachReadItsOwnDeadline(t *testing.T) {
	t.Parallel()
	g, err := NewGauges(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	clk := clock.NewFake(now)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.Run(ctx, clk, 50*time.Millisecond,
			func(ctx context.Context) (Lag, error) { <-ctx.Done(); return Lag{}, ctx.Err() },
			func(ctx context.Context) (Freshness, error) {
				if err := ctx.Err(); err != nil {
					return Freshness{}, err
				}
				return freshnessOf([]mdsqlc.LatestTicksRow{row("ACME", time.Second)}, now), nil
			},
			func(error) {})
	}()
	clk.BlockUntilWaiters(1) // the first cycle is over
	n := promtest.CollectAndCount(g.freshness)
	cancel()
	<-done
	if n != 2 {
		t.Errorf("%d freshness series after a lag timeout; want ACME and all", n)
	}
}
