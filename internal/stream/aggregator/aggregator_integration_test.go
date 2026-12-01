//go:build integration

package aggregator_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// recentT0 replaces the unit tests' fixed t0 here: migration 0004's retention job removes tick
// chunks older than 14 days, even in the middle of a test.
func recentT0() time.Time { return clock.Real{}.Now().UTC().Truncate(time.Hour).Add(-24 * time.Hour) }

// pgEnv is one test's marketdata database with a real aggregator on it.
type pgEnv struct {
	pool  *pgxpool.Pool
	ticks *processor.PGStore
	agg   *aggregator.Aggregator
	m     *aggregator.Metrics
}

func newPGEnv(t *testing.T, pub aggregator.Publisher) *pgEnv {
	t.Helper()
	db := tc.NewTimescale(t)
	if err := tc.ApplyMigrations(t, db.DSN, "marketdata"); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	m, err := aggregator.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return &pgEnv{
		pool: pool, ticks: processor.NewPGStore(pool, "g", "market.ticks", clock.Real{}.Now), m: m,
		agg: aggregator.New(aggregator.Config{ProvisionalInterval: 100 * time.Millisecond, AllowedLateness: 30 * time.Second, MaxDirty: 100_000},
			aggregator.Deps{Store: aggregator.NewPGStore(pool), Publisher: pub, Registry: reg, Clock: clock.Real{}, Metrics: m}),
	}
}

// ingest stores ticks and marks their windows dirty, as a processor batch does.
func (e *pgEnv) ingest(t *testing.T, ts ...domain.Tick) {
	t.Helper()
	rows := make([]processor.Row, len(ts))
	var ws []processor.DirtyWindow
	for i, tk := range ts {
		rows[i] = processor.Row{Tick: tk}
		for _, size := range domain.WindowSizes() {
			w, _ := domain.WindowFor(tk.EventTime, size)
			ws = append(ws, processor.DirtyWindow{Symbol: tk.Symbol, Window: w})
		}
	}
	if _, err := e.ticks.Persist(t.Context(), rows, nil); err != nil {
		t.Fatal(err)
	}
	if err := e.agg.MarkDirty(t.Context(), ws); err != nil {
		t.Fatal(err)
	}
}

func (e *pgEnv) settle(t *testing.T) {
	t.Helper()
	for range 1000 {
		res, err := e.agg.Cycle(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if res.Recomputed == 0 {
			return
		}
	}
	t.Fatal("the aggregator never settles")
}

// dump is market_aggregates without the bookkeeping columns, one line per row, in key order.
func (e *pgEnv) dump(t *testing.T) []string {
	t.Helper()
	rows, err := e.pool.Query(t.Context(), `SELECT symbol, window_size, window_start, open, high, low, close, volume, vwap, event_count,
		moving_avg, volatility, anomaly, status, input_hash FROM market_aggregates ORDER BY 1, 2, 3 LIMIT 100000`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprint(vals...))
	}
	return out
}

// TestPGStore_GoldenFinalAndNoRedundantWrite: worked example 1 through the real queries, finalized
// by a later tick; re-running the recompute for unchanged input does not touch the row (its
// version and its xmin, the transaction that last wrote it, stay the same).
func TestPGStore_GoldenFinalAndNoRedundantWrite(t *testing.T) {
	t0 := recentT0()
	e := newPGEnv(t, nil)
	e.ingest(t,
		tick("a", "ACME", t0.Add(5*time.Second), "100.00", "10", 1),
		tick("b", "ACME", t0.Add(20*time.Second), "101.50", "5", 2),
		tick("c", "ACME", t0.Add(40*time.Second), "99.75", "20", 3),
		tick("d", "ACME", t0.Add(59999*time.Millisecond), "100.25", "15", 4),
		tick("e", "ACME", t0.Add(90*time.Second), "100", "1", 5),
	)
	e.settle(t)
	read := func() (string, int64, string) {
		var row, xmin string
		var version int64
		if err := e.pool.QueryRow(t.Context(), `SELECT concat_ws(' ', open, high, low, close, volume, vwap, event_count, status, input_hash), version, xmin::text
			FROM market_aggregates WHERE symbol = 'ACME' AND window_size = '1m' AND window_start = $1 LIMIT 1`, t0).Scan(&row, &version, &xmin); err != nil {
			t.Fatal(err)
		}
		return row, version, xmin
	}
	row, version, xmin := read()
	if want := "100 101.5 99.75 100.25 50 100.125 4 final 40b395eaa29be6f59881ada1804095a0b13309429bdaf4e86c1a7e2ed2167ea0"; row != want {
		t.Errorf("row\n got %s\nwant %s", row, want)
	}
	e.ingest(t, tick("b", "ACME", t0.Add(20*time.Second), "101.50", "5", 2)) // a duplicate
	e.settle(t)
	if _, v, x := read(); v != version || x != xmin {
		t.Errorf("an unchanged recompute wrote the row: version %d→%d, xmin %s→%s", version, v, xmin, x)
	}
	var dirty int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM market_dirty_windows`).Scan(&dirty); err != nil || dirty != 0 {
		t.Errorf("dirty windows left: %d (%v)", dirty, err)
	}
}

// TestPGStore_ClearDirtyKeepsARemarkedWindow: a window marked again while a cycle recomputed it
// stays dirty, so the newer ticks are not lost.
func TestPGStore_ClearDirtyKeepsARemarkedWindow(t *testing.T) {
	t0 := recentT0()
	e := newPGEnv(t, nil)
	s := aggregator.NewPGStore(e.pool)
	k := aggregator.Key{Symbol: "ACME", Size: domain.Window1m, Start: t0}
	if err := s.MarkDirty(t.Context(), []aggregator.Key{k}); err != nil {
		t.Fatal(err)
	}
	marks, err := s.Dirty(t.Context(), 10)
	if err != nil || len(marks) != 1 || marks[0].Key != k {
		t.Fatalf("Dirty = %v, %v", marks, err)
	}
	if err := s.MarkDirty(t.Context(), []aggregator.Key{k}); err != nil { // marked again meanwhile
		t.Fatal(err)
	}
	if err := s.ClearDirty(t.Context(), marks); err != nil {
		t.Fatal(err)
	}
	if n, err := s.CountDirty(t.Context(), 10); err != nil || n != 1 {
		t.Errorf("CountDirty = %d, %v; want the re-marked window to stay", n, err)
	}
}

// TestConvergence_RealDatabase is task 05.05 §8's convergence through the real queries, on a few
// seeds (the 50-seed run is TestConvergence_OrderDuplicationReplay on the in-memory store): the
// same unique ticks, shuffled, duplicated and partly replayed into fresh databases, give
// identical market_aggregates (bookkeeping columns excluded).
func TestConvergence_RealDatabase(t *testing.T) {
	t0 := recentT0()
	r := rand.New(rand.NewPCG(5050, 0)) //nolint:gosec // G404: seeded test randomness
	var unique []domain.Tick
	for i := range 300 {
		at := t0.Add(time.Duration(i)*5*time.Second - time.Duration(r.IntN(20))*time.Second)
		unique = append(unique, tick(fmt.Sprintf("u%03d", i), []string{"ACME", "BOLT"}[i%2], at, fmt.Sprintf("%d.%02d", 50+r.IntN(5), r.IntN(100)), fmt.Sprint(1+r.IntN(9)), int64(i)))
	}
	var want []string
	for seed := range uint64(3) {
		e := newPGEnv(t, nil)
		rs := rand.New(rand.NewPCG(seed, 7)) //nolint:gosec // G404: seeded test randomness
		feed := append(slices.Clone(unique), unique[:60]...)
		rs.Shuffle(len(feed), func(i, j int) { feed[i], feed[j] = feed[j], feed[i] })
		for len(feed) > 0 {
			n := min(len(feed), 1+rs.IntN(50))
			batch := slices.Clone(feed[:n])
			slices.SortFunc(batch, func(a, b domain.Tick) int { return strings.Compare(a.EventID, b.EventID) })
			batch = slices.CompactFunc(batch, func(a, b domain.Tick) bool { return a.EventID == b.EventID }) // one batch inserts a tick once
			e.ingest(t, batch...)
			feed = feed[n:]
			if rs.IntN(3) == 0 {
				if _, err := e.agg.Cycle(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
		}
		e.settle(t)
		got := e.dump(t)
		if len(got) == 0 {
			t.Fatal("no aggregates")
		}
		if want == nil {
			want = got
			continue
		}
		if !slices.Equal(got, want) {
			for i := range min(len(got), len(want)) {
				if got[i] != want[i] {
					t.Fatalf("seed %d, row %d:\n got %s\nwant %s", seed, i, got[i], want[i])
				}
			}
			t.Fatalf("seed %d: %d rows, seed 0 had %d", seed, len(got), len(want))
		}
	}
}

// TestEndToEnd_LateTicksAndPublishing runs the processor with the aggregator as its WindowSink on
// a real broker and database (task 05.05 §8): a late tick within the bound recomputes its final
// window and bumps its version; one beyond the bound goes to the DLQ and leaves the aggregate
// unchanged; written windows are published to market.aggregates.
func TestEndToEnd_LateTicksAndPublishing(t *testing.T) {
	k := kafkatest.Start(t)
	ticksTopic, invalidTopic, aggTopic := k.Topic(t, 1), k.Topic(t, 1), aggregator.TopicAggregates
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	resp, err := adm.CreateTopic(t.Context(), 1, 1, nil, aggTopic) // the fixed topic: shared by repeated runs
	if err == nil {
		err = resp.Err
	}
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		t.Fatalf("create %s: %v", aggTopic, err)
	}
	adm.Close()
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer kp.Close(context.Background())
	e := newPGEnv(t, kp)
	reg, _ := events.NewRegistry()

	now := clock.Real{}.Now().UTC().Truncate(time.Minute).Add(-time.Hour)
	value := func(id string, at time.Time, price string) []byte {
		return fmt.Appendf(nil, `{"event_id":%q,"event_type":"market.tick","event_version":1,"occurred_at":%q,"producer":"t","correlation_id":"c","aggregate_id":"ACME",`+
			`"payload":{"event_id":%q,"symbol":"ACME","event_time":%q,"price":%s,"size":1,"source":"synthetic","sequence":1}}`, id, at.Format(time.RFC3339Nano), id, at.Format(time.RFC3339Nano), price)
	}
	publish := func(vals ...[]byte) {
		recs := make([]*kgo.Record, len(vals))
		for i, v := range vals {
			recs[i] = &kgo.Record{Topic: ticksTopic, Key: []byte("ACME"), Value: v}
		}
		if err := kp.Produce(t.Context(), recs...); err != nil {
			t.Fatal(err)
		}
	}
	// One tick a minute for 20 minutes: minute 0 is final long before the end.
	var vals [][]byte
	for i := range 20 {
		vals = append(vals, value(fmt.Sprintf("m%02d", i), now.Add(time.Duration(i)*time.Minute), "100"))
	}
	publish(vals...)

	pm, _ := processor.NewMetrics(obs.NewRegistry())
	p := processor.New(processor.Config{Group: "live", Topic: ticksTopic, InvalidTopic: invalidTopic, BatchSize: 500, BatchMaxWait: 100 * time.Millisecond,
		AllowedLateness: 30 * time.Second, MaxLateness: 10 * time.Minute},
		processor.Deps{DLQ: kp, Store: processor.NewPGStore(e.pool, "live", ticksTopic, clock.Real{}.Now), Sink: e.agg, Registry: reg, Clock: clock.Real{}, Metrics: pm})
	cons, err := kafka.NewStreamConsumer(k.Config(), "live", ticksTopic, p, kafka.StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{}, 2)
	go func() { _ = p.Run(ctx, cons); done <- struct{}{} }()
	go func() { _ = e.agg.Run(ctx); done <- struct{}{} }()
	defer func() { cancel(); <-done; <-done; cons.Close() }()

	version := func(minute int) (int64, string) {
		var v int64
		var cl string
		err := e.pool.QueryRow(t.Context(), `SELECT version, close::text FROM market_aggregates WHERE symbol = 'ACME' AND window_size = '1m' AND window_start = $1 AND status = 'final' LIMIT 1`,
			now.Add(time.Duration(minute)*time.Minute)).Scan(&v, &cl)
		if err != nil {
			return 0, ""
		}
		return v, cl
	}
	tc.WaitFor(t, func() bool { v, _ := version(15); return v > 0 }, time.Minute)
	v15, _ := version(15)

	// Within the bound: minute 15 ended 4 min before the watermark (minute 19 - 30 s).
	publish(value("late-ok", now.Add(15*time.Minute+50*time.Second), "200"))
	tc.WaitFor(t, func() bool { v, c := version(15); return v == v15+1 && c == "200" }, time.Minute)

	// Beyond the bound: minute 2 ended over 16 min before the watermark.
	v2, c2 := version(2)
	publish(value("late-dlq", now.Add(2*time.Minute+50*time.Second), "300"))
	tc.WaitFor(t, func() bool { return testutil.ToFloat64(pm.DLQ.WithLabelValues("too_late")) == 1 }, time.Minute)
	if v, c := version(2); v != v2 || c != c2 {
		t.Errorf("minute 2 changed after a too-late tick: version %d→%d, close %s→%s", v2, v, c2, c)
	}

	// Published: at least one valid event per written window, keyed by symbol.
	ac, err := kafka.NewConsumer(k.Config(), "agg-reader", aggTopic)
	if err != nil {
		t.Fatal(err)
	}
	defer ac.Close()
	pctx, pcancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer pcancel()
	var got int
	for got == 0 && pctx.Err() == nil {
		recs, err := ac.Poll(pctx, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			if string(r.Key) != "ACME" {
				t.Errorf("key %q", r.Key)
			}
			if err := reg.Validate("envelope.v1", r.Value); err != nil {
				t.Errorf("%v: %s", err, base64.StdEncoding.EncodeToString(r.Value))
			}
			got++
		}
	}
	if got == 0 {
		t.Error("no market.aggregates events")
	}
}

// TestPGStore_FinalizableSkipsWindowsWithoutTicks (05.05 review): an open row whose ticks are
// gone (retention, 0004) cannot be recomputed, so the finalize query must not return it, or it
// would come back every cycle.
func TestPGStore_FinalizableSkipsWindowsWithoutTicks(t *testing.T) {
	t0 := recentT0()
	e := newPGEnv(t, nil)
	s := aggregator.NewPGStore(e.pool)
	one := decimal.NewFromInt(1)
	for _, start := range []time.Time{t0, t0.Add(time.Minute)} { // two open rows
		if _, _, err := s.Upsert(t.Context(), aggregator.Row{Key: aggregator.Key{Symbol: "ACME", Size: domain.Window1m, Start: start},
			Open: one, High: one, Low: one, Close: one, Volume: one, VWAP: one, Count: 1, Status: aggregator.StatusOpen,
			InputHash: "h", LastUpdatedAt: t0}); err != nil {
			t.Fatal(err)
		}
	}
	// Only the second window still has a tick; a later tick puts the watermark past both.
	e.ingest(t, tick("kept", "ACME", t0.Add(time.Minute+10*time.Second), "1", "1", 1), tick("later", "ACME", t0.Add(10*time.Minute), "1", "1", 2))
	keys, err := s.Finalizable(t.Context(), 30*time.Second, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || !keys[0].Start.Equal(t0.Add(time.Minute)) {
		t.Errorf("Finalizable = %v; want only the window that still has ticks", keys)
	}
}
