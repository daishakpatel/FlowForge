//go:build integration

package monitor_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/monitor"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

func newDB(t *testing.T) *pgxpool.Pool {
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
	return pool
}

func tickRecord(topic, id, sym string, at time.Time) *kgo.Record {
	v := fmt.Appendf(nil, `{"event_id":%q,"event_type":"market.tick","event_version":1,"occurred_at":%q,"producer":"t","correlation_id":"c","aggregate_id":%q,`+
		`"payload":{"event_id":%q,"symbol":%q,"event_time":%q,"price":10,"size":1,"source":"synthetic","sequence":1}}`,
		id, at.Format(time.RFC3339Nano), sym, id, sym, at.Format(time.RFC3339Nano))
	return &kgo.Record{Topic: topic, Key: []byte(sym), Value: v}
}

// live runs the processor as group on topic into pool until the returned stop is called.
func live(t *testing.T, k *kafkatest.Broker, topic, group string, pool *pgxpool.Pool, reg *events.Registry) (stop func()) {
	t.Helper()
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	m, err := processor.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	p := processor.New(processor.Config{Group: group, Topic: topic, InvalidTopic: k.Topic(t, 1), BatchSize: 500, BatchMaxWait: 100 * time.Millisecond,
		AllowedLateness: 30 * time.Second, MaxLateness: 10 * time.Minute, CommitInterval: 100 * time.Millisecond},
		processor.Deps{DLQ: kp, Store: processor.NewPGStore(pool, group, topic, clock.Real{}.Now), Registry: reg, Clock: clock.Real{}, Metrics: m})
	cons, err := kafka.NewStreamConsumer(k.Config(), group, topic, p, kafka.StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = p.Run(ctx, cons) })
	return func() { cancel(); wg.Wait(); cons.Close(); kp.Close(context.Background()) }
}

// TestLagAndFreshness_FollowAStalledProcessor (task 05.09 §8): with the processor running, lag
// drains to 0 and freshness follows the newest tick; stopped, lag grows by what was produced;
// resumed, it drains again.
func TestLagAndFreshness_FollowAStalledProcessor(t *testing.T) {
	k := kafkatest.Start(t)
	topic, group := k.Topic(t, 2), kafkatest.Name("live")
	pool := newDB(t)
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	base := clock.Real{}.Now().UTC().Add(-time.Hour).Truncate(time.Minute)
	produce := func(from, n int) {
		var recs []*kgo.Record
		for i := from; i < from+n; i++ {
			recs = append(recs, tickRecord(topic, fmt.Sprintf("e%d", i), []string{"ACME", "BETA"}[i%2], base.Add(time.Duration(i)*time.Second)))
		}
		if err := cl.ProduceSync(t.Context(), recs...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	lag := func() int64 {
		l, err := monitor.ReadLag(t.Context(), adm, group, topic, clock.Real{}.Now())
		if err != nil {
			return -1 // the group's coordinator may still be loading
		}
		return l.Total
	}

	produce(0, 50)
	stop := live(t, k, topic, group, pool, reg)
	tc.WaitFor(t, func() bool { return lag() == 0 }, time.Minute)
	stop()
	f, err := monitor.ReadFreshness(t.Context(), pool, clock.Real{}.Now())
	if err != nil || f.SymbolCount != 2 || !f.LatestEventTime.Equal(base.Add(49*time.Second)) {
		t.Fatalf("freshness %+v, %v; want 2 symbols, the latest at 49 s", f, err)
	}

	produce(50, 30) // the processor is stopped: lag grows by exactly what was produced
	if got := lag(); got != 30 {
		t.Fatalf("lag with the processor stopped = %d; want 30", got)
	}
	stop = live(t, k, topic, group, pool, reg)
	defer stop()
	tc.WaitFor(t, func() bool { return lag() == 0 }, time.Minute)
	f, err = monitor.ReadFreshness(t.Context(), pool, clock.Real{}.Now())
	if err != nil || !f.LatestEventTime.Equal(base.Add(79*time.Second)) {
		t.Errorf("freshness after resuming %+v, %v; want the latest at 79 s", f, err)
	}
}

// seed stores ticks of sym at the given minutes after base and aggregates them.
func seed(t *testing.T, pool *pgxpool.Pool, base time.Time, sym string, minutes ...int) {
	t.Helper()
	store := processor.NewPGStore(pool, "seed", "market.ticks", clock.Real{}.Now)
	m, err := aggregator.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	agg := aggregator.New(aggregator.Config{ProvisionalInterval: time.Second, AllowedLateness: 30 * time.Second, MaxDirty: 100_000},
		aggregator.Deps{Store: aggregator.NewPGStore(pool), Registry: reg, Clock: clock.Real{}, Metrics: m})
	var rows []processor.Row
	var dirty []processor.DirtyWindow
	for _, mi := range minutes {
		at := base.Add(time.Duration(mi)*time.Minute + 10*time.Second)
		rows = append(rows, processor.Row{Tick: domain.Tick{EventID: fmt.Sprintf("%s-%d", sym, mi), Symbol: sym, EventTime: at,
			Price: decimal.NewFromInt(int64(100 + mi)), Size: decimal.NewFromInt(1), Source: "test"}})
		for _, size := range domain.WindowSizes() {
			w, _ := domain.WindowFor(at, size)
			dirty = append(dirty, processor.DirtyWindow{Symbol: sym, Window: w})
		}
	}
	if _, err := store.Persist(t.Context(), rows, nil); err != nil {
		t.Fatal(err)
	}
	if err := agg.MarkDirty(t.Context(), dirty); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		res, err := agg.Cycle(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if res.Recomputed == 0 {
			return
		}
	}
	t.Fatal("the aggregator never settles")
}

// TestServiceAndQuality_ReadTheStoredWindows: the API's OHLCV and symbol reads return the stored
// windows (prices exact), and the quality check finds the seeded gap (task 05.09 §8).
func TestServiceAndQuality_ReadTheStoredWindows(t *testing.T) {
	pool := newDB(t)
	now := clock.Real{}.Now().UTC()
	base := now.Add(-time.Hour).Truncate(time.Minute)
	seed(t, pool, base, "ACME", 0, 1, 2, 3, 7, 8, 9) // minutes 4-6 missing
	svc := monitor.NewService(monitor.Config{}, monitor.Deps{DB: pool, Clock: clock.Real{}})
	ws, err := svc.OHLCV(t.Context(), monitor.OHLCVQuery{Symbol: "ACME", Size: domain.Window1m, From: base, To: base.Add(10 * time.Minute), Limit: 100})
	if err != nil || len(ws) != 7 || ws[0].Close != "100" || ws[6].Close != "109" || !ws[0].WindowStart.Equal(base) {
		t.Fatalf("OHLCV: %d windows %+v, %v; want 7, closes 100…109", len(ws), ws, err)
	}
	syms, err := svc.Symbols(t.Context(), 10)
	if err != nil || len(syms) != 1 || syms[0].Symbol != "ACME" || !syms[0].LatestWindowStart.Equal(base.Add(9*time.Minute)) {
		t.Errorf("symbols %+v, %v", syms, err)
	}
	if _, err := svc.Lag(t.Context()); err == nil {
		t.Error("lag without Kafka must be unavailable")
	}
	// The API's cursor resumes a nanosecond after the last window; PostgreSQL keeps microseconds,
	// so the bounds must still exclude that window (from) and include the last one (to).
	ws, err = svc.OHLCV(t.Context(), monitor.OHLCVQuery{Symbol: "ACME", Size: domain.Window1m,
		From: base.Add(time.Nanosecond), To: base.Add(9*time.Minute + time.Nanosecond), Limit: 100})
	if err != nil || len(ws) != 6 || !ws[0].WindowStart.Equal(base.Add(time.Minute)) || !ws[5].WindowStart.Equal(base.Add(9*time.Minute)) {
		t.Errorf("OHLCV from base+1ns to minute 9+1ns: %d windows %+v, %v; want minutes 1-3 and 7-9", len(ws), ws, err)
	}
	f, err := monitor.ReadFreshness(t.Context(), pool, now)
	if err != nil || f.SymbolCount != 1 || f.Symbols[0].Symbol != "ACME" || !f.LatestEventTime.Equal(base.Add(9*time.Minute+10*time.Second)) {
		t.Errorf("freshness %+v, %v; want ACME, latest at 9 min 10 s", f, err)
	}

	spec := quality.Spec{Symbols: []string{"ACME", "NONE"}, Size: domain.Window1m, From: base, To: base.Add(10 * time.Minute),
		Now: base.Add(10 * time.Minute), Thresholds: quality.DefaultThresholds()}
	in, err := quality.Load(t.Context(), pool, spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := in.Latest["NONE"]; ok || !in.Latest["ACME"].Equal(base.Add(9*time.Minute+10*time.Second)) {
		t.Errorf("latest ticks %v; want ACME's at 9 min 10 s and none for NONE", in.Latest)
	}
	r := quality.Check(spec, in)
	only := func(k quality.Kind, sym string) []quality.Finding {
		return slices.DeleteFunc(slices.Clone(r.Findings), func(f quality.Finding) bool { return f.Kind != k || f.Symbol != sym })
	}
	gaps, stale := only(quality.KindGap, "ACME"), only(quality.KindStaleness, "NONE")
	if r.Expected != 20 || r.Present != 7 || len(gaps) != 1 || !gaps[0].From.Equal(base.Add(4*time.Minute)) || gaps[0].Value != 3 ||
		len(stale) != 1 || stale[0].Message != "no tick" || len(only(quality.KindStaleness, "ACME")) != 0 {
		t.Errorf("quality report %+v; want 7 of 20 windows, ACME's 3-window gap from minute 4, NONE stale with no tick", r)
	}

	// The API's quality route (07.02) runs the same check through the service, as of now: ACME's
	// last tick is 50 minutes old, so it is stale too, and the report fails.
	q, err := svc.Quality(t.Context(), "ACME", domain.Window1m, base, base.Add(10*time.Minute))
	qr := func(k quality.Kind) int {
		return len(slices.DeleteFunc(slices.Clone(q.Findings), func(f quality.Finding) bool { return f.Kind != k }))
	}
	if err != nil || q.Expected != 10 || q.Present != 7 || q.Passed || qr(quality.KindGap) != 1 || qr(quality.KindStaleness) != 1 {
		t.Errorf("Service.Quality %+v, %v; want 7 of 10 windows, one gap, ACME stale, not passed", q, err)
	}
}
