package aggregator_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

func TestMain(m *testing.M) { tc.LeakCheck(m) }

var t0 = time.Date(2026, 11, 2, 14, 30, 0, 0, time.UTC)

// memStore is aggregator.Store in memory, with market_ticks' dedupe and the upsert's guard.
type memStore struct {
	mu     sync.Mutex
	ticks  map[string][]domain.Tick // by symbol
	seen   map[string]bool          // event_id|event_time
	dirty  map[aggregator.Key]int64
	gen    int64
	rows   map[aggregator.Key]aggregator.Row
	writes int
	reads  int // Ticks calls: one per recompute
	// Failure injection.
	failTicks   map[aggregator.Key]bool // Ticks of these keys fails
	failMarks   int                     // fail this many MarkDirty calls
	afterUpsert func()                  // runs after each write
}

func newMemStore() *memStore {
	return &memStore{ticks: map[string][]domain.Tick{}, seen: map[string]bool{}, dirty: map[aggregator.Key]int64{}, rows: map[aggregator.Key]aggregator.Row{}}
}

// insert stores ticks like the processor and returns the windows they touched.
func (s *memStore) insert(ts ...domain.Tick) []processor.DirtyWindow {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []processor.DirtyWindow
	for _, t := range ts {
		k := t.EventID + "|" + t.EventTime.String()
		if !s.seen[k] {
			s.seen[k] = true
			s.ticks[t.Symbol] = append(s.ticks[t.Symbol], t)
		}
		for _, size := range domain.WindowSizes() {
			w, _ := domain.WindowFor(t.EventTime, size)
			out = append(out, processor.DirtyWindow{Symbol: t.Symbol, Window: w})
		}
	}
	return out
}

func (s *memStore) MarkDirty(_ context.Context, ks []aggregator.Key) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failMarks > 0 {
		s.failMarks--
		return errors.New("db blip")
	}
	for _, k := range ks {
		s.gen++
		s.dirty[k] = s.gen
	}
	return nil
}

func (s *memStore) Dirty(_ context.Context, limit int) ([]aggregator.Mark, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []aggregator.Mark
	for k, g := range s.dirty {
		out = append(out, aggregator.Mark{Key: k, Generation: g})
	}
	slices.SortFunc(out, func(a, b aggregator.Mark) int { return cmp.Compare(a.Generation, b.Generation) })
	return out[:min(limit, len(out))], nil
}

func (s *memStore) ClearDirty(_ context.Context, ms []aggregator.Mark) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range ms {
		if s.dirty[m.Key] == m.Generation {
			delete(s.dirty, m.Key)
		}
	}
	return nil
}

func (s *memStore) CountDirty(_ context.Context, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return min(len(s.dirty), limit), nil
}

func (s *memStore) latest(symbol string) time.Time {
	var l time.Time
	for _, t := range s.ticks[symbol] {
		if t.EventTime.After(l) {
			l = t.EventTime
		}
	}
	return l
}

func (s *memStore) Finalizable(_ context.Context, allowed time.Duration, limit int) ([]aggregator.Key, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []aggregator.Key
	for k, r := range s.rows {
		if r.Status == aggregator.StatusOpen && !k.End().After(s.latest(k.Symbol).Add(-allowed)) && s.hasTicks(k) {
			out = append(out, k)
		}
	}
	slices.SortFunc(out, func(a, b aggregator.Key) int { return a.Start.Compare(b.Start) })
	return out[:min(limit, len(out))], nil
}

func (s *memStore) hasTicks(k aggregator.Key) bool {
	for _, t := range s.ticks[k.Symbol] {
		if !t.EventTime.Before(k.Start) && t.EventTime.Before(k.End()) {
			return true
		}
	}
	return false
}

func (s *memStore) Ticks(_ context.Context, k aggregator.Key) ([]domain.Tick, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	if s.failTicks[k] {
		return nil, errors.New("window too large")
	}
	var out []domain.Tick
	for _, t := range s.ticks[k.Symbol] {
		if !t.EventTime.Before(k.Start) && t.EventTime.Before(k.End()) {
			out = append(out, t)
		}
	}
	return out, nil
}

func (s *memStore) LatestTick(_ context.Context, symbol string) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latest(symbol), nil
}

func (s *memStore) Get(_ context.Context, k aggregator.Key) (aggregator.Row, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.rows[k]
	return r, ok, nil
}

func (s *memStore) PreviousFinalCloses(_ context.Context, k aggregator.Key, n int) ([]decimal.Decimal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var prev []aggregator.Row
	for pk, r := range s.rows {
		if pk.Symbol == k.Symbol && pk.Size == k.Size && pk.Start.Before(k.Start) && r.Status == aggregator.StatusFinal {
			prev = append(prev, r)
		}
	}
	slices.SortFunc(prev, func(a, b aggregator.Row) int { return a.Start.Compare(b.Start) })
	prev = prev[max(0, len(prev)-n):]
	out := make([]decimal.Decimal, len(prev))
	for i, r := range prev {
		out[i] = r.Close
	}
	return out, nil
}

func (s *memStore) Upsert(_ context.Context, r aggregator.Row) (int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.rows[r.Key]
	if ok && old.SameComputed(r) {
		return old.Version, false, nil
	}
	r.Version = 1
	if ok {
		r.Version = old.Version + 1
	}
	s.rows[r.Key] = r
	s.writes++
	if s.afterUpsert != nil {
		s.afterUpsert()
	}
	return r.Version, true, nil
}

func (s *memStore) Later(_ context.Context, k aggregator.Key, n int) ([]aggregator.Key, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []aggregator.Key
	for pk := range s.rows {
		if pk.Symbol == k.Symbol && pk.Size == k.Size && pk.Start.After(k.Start) {
			out = append(out, pk)
		}
	}
	slices.SortFunc(out, func(a, b aggregator.Key) int { return a.Start.Compare(b.Start) })
	return out[:min(n, len(out))], nil
}

type fakePub struct {
	mu   sync.Mutex
	recs []*kgo.Record
	err  error
}

func (p *fakePub) Produce(ctx context.Context, recs ...*kgo.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	if err := ctx.Err(); err != nil { // like ProduceSync
		return err
	}
	p.recs = append(p.recs, recs...)
	return nil
}

type harness struct {
	store *memStore
	pub   *fakePub
	agg   *aggregator.Aggregator
	m     *aggregator.Metrics
	reg   *events.Registry
}

func newHarness(t *testing.T, mutate ...func(*aggregator.Config)) *harness {
	t.Helper()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	m, err := aggregator.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	cfg := aggregator.Config{ProvisionalInterval: 5 * time.Second, AllowedLateness: 30 * time.Second, MaxDirty: 100_000, CycleLimit: 1000}
	for _, f := range mutate {
		f(&cfg)
	}
	h := &harness{store: newMemStore(), pub: &fakePub{}, m: m, reg: reg}
	h.agg = aggregator.New(cfg, aggregator.Deps{Store: h.store, Publisher: h.pub, Registry: reg, Clock: clock.NewFake(t0.Add(time.Hour)), Metrics: m})
	return h
}

// ingest stores ticks and marks their windows dirty, as the processor's batch does.
func (h *harness) ingest(t *testing.T, ts ...domain.Tick) {
	t.Helper()
	if err := h.agg.MarkDirty(t.Context(), h.store.insert(ts...)); err != nil {
		t.Fatal(err)
	}
}

// settle runs cycles until nothing is dirty or finalizable.
func (h *harness) settle(t *testing.T) {
	t.Helper()
	for i := 0; ; i++ {
		res, err := h.agg.Cycle(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if res.Recomputed == 0 {
			return
		}
		if i > 1000 {
			t.Fatal("the aggregator never settles")
		}
	}
}

func (h *harness) row(t *testing.T, symbol string, size domain.WindowSize, start time.Time) aggregator.Row {
	t.Helper()
	r, ok := h.store.rows[aggregator.Key{Symbol: symbol, Size: size, Start: start}]
	if !ok {
		t.Fatalf("no %s %s row at %s", symbol, size, start.Format(time.TimeOnly))
	}
	return r
}

func tick(id, symbol string, at time.Time, price, size string, seq int64) domain.Tick {
	return domain.Tick{EventID: id, Symbol: symbol, EventTime: at, Price: decimal.RequireFromString(price), Size: decimal.RequireFromString(size), Source: "test", Seq: seq}
}

// TestRecompute_GoldenWindow is worked example 1 of market-data-math.md, finalized by a later tick.
func TestRecompute_GoldenWindow(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	h.ingest(t,
		tick("a", "ACME", t0.Add(5*time.Second), "100.00", "10", 1),
		tick("b", "ACME", t0.Add(20*time.Second), "101.50", "5", 2),
		tick("c", "ACME", t0.Add(40*time.Second), "99.75", "20", 3),
		tick("d", "ACME", t0.Add(59999*time.Millisecond), "100.25", "15", 4),
	)
	h.settle(t)
	r := h.row(t, "ACME", domain.Window1m, t0)
	if r.Status != aggregator.StatusOpen {
		t.Errorf("status %s before the watermark passed; want open", r.Status)
	}
	h.ingest(t, tick("e", "ACME", t0.Add(90*time.Second), "100", "1", 5)) // latest 14:31:30: watermark 14:31:00 = the end
	h.settle(t)
	r = h.row(t, "ACME", domain.Window1m, t0)
	want := "open 100 high 101.5 low 99.75 close 100.25 volume 50 vwap 100.125 count 4 final " +
		"40b395eaa29be6f59881ada1804095a0b13309429bdaf4e86c1a7e2ed2167ea0"
	got := fmt.Sprintf("open %s high %s low %s close %s volume %s vwap %s count %d %s %s",
		r.Open, r.High, r.Low, r.Close, r.Volume, r.VWAP, r.Count, r.Status, r.InputHash)
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if r5 := h.row(t, "ACME", domain.Window5m, t0); r5.Count != 5 || r5.Status != aggregator.StatusOpen {
		t.Errorf("5m window: %d ticks, %s; want 5 from the ticks directly, open", r5.Count, r5.Status)
	}
}

// closes builds one final 1m window per close, one tick each, a minute apart from t0.
func closes(t *testing.T, h *harness, symbol string, cs ...string) {
	t.Helper()
	for i, c := range cs {
		h.ingest(t, tick(fmt.Sprintf("%s-%d", symbol, i), symbol, t0.Add(time.Duration(i)*time.Minute), c, "1", int64(i)))
	}
	h.settle(t)
}

// TestIndicators_Golden is worked examples 2 and 3 and the anomaly example of market-data-math.md.
func TestIndicators_Golden(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	closes(t, h, "MA", "10", "11", "12", "13", "14", "15", "15") // the last one only finalizes the 15
	if r := h.row(t, "MA", domain.Window1m, t0.Add(5*time.Minute)); r.MovingAvg == nil || r.MovingAvg.String() != "13" {
		t.Errorf("moving average %v, want 13", r.MovingAvg)
	}
	if r := h.row(t, "MA", domain.Window1m, t0.Add(3*time.Minute)); r.MovingAvg != nil {
		t.Errorf("moving average %v with 4 closes; want null", r.MovingAvg)
	}

	h = newHarness(t)
	var cs []string
	for i := range 20 {
		cs = append(cs, []string{"100", "102"}[i%2])
	}
	closes(t, h, "Z", append(cs, "110", "102", "102")...)
	spike := h.row(t, "Z", domain.Window1m, t0.Add(20*time.Minute))
	if !spike.Anomaly {
		t.Error("close 110 after 100/102 alternating is not flagged")
	}
	for _, i := range []int{19, 21, 22} { // the flag is on the spike's window only
		if r := h.row(t, "Z", domain.Window1m, t0.Add(time.Duration(i)*time.Minute)); r.Anomaly {
			t.Errorf("window %d flagged", i)
		}
	}
	if r := h.row(t, "Z", domain.Window1m, t0.Add(9*time.Minute)); r.Anomaly || r.Volatility != nil {
		t.Errorf("window 9: anomaly %v, volatility %v; want neither with 9 previous closes", r.Anomaly, r.Volatility)
	}

	h = newHarness(t, func(c *aggregator.Config) { c.Indicators.VolatilityWindows = 4 })
	closes(t, h, "VOL", "100", "110", "99", "108.9", "108.9")
	if r := h.row(t, "VOL", domain.Window1m, t0.Add(3*time.Minute)); r.Volatility == nil || math.Abs(*r.Volatility-0.11585728004354241) > 1e-12 { // float64: last bits vary (market-data-math.md)
		t.Errorf("volatility %s, want 0.11585728004354241", derefF(r.Volatility))
	}
}

// TestCycle_UnchangedInputDoesNotWrite is task 05.05 §8: recomputing a window whose input did not
// change writes nothing and publishes nothing.
func TestCycle_UnchangedInputDoesNotWrite(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	closes(t, h, "ACME", "1", "2", "3")
	writes, published := h.store.writes, len(h.pub.recs)
	h.ingest(t, tick("ACME-1", "ACME", t0.Add(time.Minute), "2", "1", 1)) // a duplicate: same set of ticks
	h.settle(t)
	if h.store.writes != writes || len(h.pub.recs) != published {
		t.Errorf("a duplicate caused %d writes and %d events", h.store.writes-writes, len(h.pub.recs)-published)
	}
	if v := testutil.ToFloat64(h.m.Written.WithLabelValues("unchanged")); v == 0 {
		t.Error("unchanged recomputes are not counted")
	}
}

// TestCycle_LateTickRecomputesFinalWindow is task 05.05 §8: a late tick within the bound reopens
// nothing but recomputes its final window, whose version increments.
func TestCycle_LateTickRecomputesFinalWindow(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	closes(t, h, "ACME", "10", "11", "12", "13")
	before := h.row(t, "ACME", domain.Window1m, t0.Add(time.Minute))
	h.ingest(t, tick("late", "ACME", t0.Add(time.Minute+59*time.Second), "20", "1", 9))
	h.settle(t)
	after := h.row(t, "ACME", domain.Window1m, t0.Add(time.Minute))
	if after.Status != aggregator.StatusFinal || after.Close.String() != "20" || after.Version != before.Version+1 {
		t.Errorf("after the late tick: %s close %s version %d; want final, 20, %d", after.Status, after.Close, after.Version, before.Version+1)
	}
}

// TestCycle_CascadeIsBounded is task 05.05 §8: a changed final close recomputes at most the
// CascadeDepth windows after it.
func TestCycle_CascadeIsBounded(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	cs := make([]string, 60)
	for i := range cs {
		cs[i] = fmt.Sprint(100 + i%3)
	}
	closes(t, h, "ACME", cs...)
	reads := h.store.reads
	h.ingest(t, tick("late", "ACME", t0.Add(10*time.Minute+30*time.Second), "500", "1", 99))
	h.settle(t)
	// The window itself (1m and 5m), then at most CascadeDepth later 1m and 5m windows.
	if n := h.store.reads - reads; n > 2+2*aggregator.CascadeDepth {
		t.Errorf("%d recomputes after one late tick; want at most %d", n, 2+2*aggregator.CascadeDepth)
	}
	if r := h.row(t, "ACME", domain.Window1m, t0.Add(11*time.Minute)); r.MovingAvg == nil || !r.MovingAvg.GreaterThan(decimal.NewFromInt(150)) {
		t.Errorf("the next window's moving average %v does not include the changed close", r.MovingAvg)
	}
}

// TestConvergence_OrderDuplicationReplay is task 05.05 §8: 50 seeded runs feed the same unique
// ticks shuffled, duplicated and replayed in random batches with cycles in between, and end with
// identical rows (version and last_updated_at excluded).
func TestConvergence_OrderDuplicationReplay(t *testing.T) {
	t.Parallel()
	var unique []domain.Tick
	r := rand.New(rand.NewPCG(505, 0)) //nolint:gosec // G404: seeded test randomness
	for i := range 400 {               // 40 minutes of ticks, out of order within 25 s
		at := t0.Add(time.Duration(i)*6*time.Second - time.Duration(r.IntN(25))*time.Second)
		unique = append(unique, tick(fmt.Sprintf("u%03d", i), "ACME", at, fmt.Sprintf("%d.%02d", 100+r.IntN(5), r.IntN(100)), fmt.Sprint(1+r.IntN(9)), int64(i)))
	}
	var want map[aggregator.Key]string
	for seed := range uint64(50) {
		h := newHarness(t)
		rs := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // G404: seeded test randomness
		feed := slices.Clone(unique)
		for range 80 { // duplicates
			feed = append(feed, unique[rs.IntN(len(unique))])
		}
		feed = append(feed, unique[:100]...) // a replay of the start
		rs.Shuffle(len(feed), func(i, j int) { feed[i], feed[j] = feed[j], feed[i] })
		for len(feed) > 0 {
			n := min(len(feed), 1+rs.IntN(40))
			h.ingest(t, feed[:n]...)
			feed = feed[n:]
			if rs.IntN(3) == 0 {
				if _, err := h.agg.Cycle(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
		}
		h.settle(t)
		got := map[aggregator.Key]string{}
		for k, row := range h.store.rows {
			ma, vol := deref(row.MovingAvg), derefF(row.Volatility)
			row.Version, row.LastUpdatedAt, row.MovingAvg, row.Volatility = 0, time.Time{}, nil, nil
			got[k] = fmt.Sprintf("%+v %s %s", row, ma, vol)
		}
		if want == nil {
			want = got
			continue
		}
		if !maps.Equal(got, want) {
			for k := range want {
				if got[k] != want[k] {
					t.Fatalf("seed %d: %v\n got %s\nwant %s", seed, k, got[k], want[k])
				}
			}
			t.Fatalf("seed %d: %d rows, want %d", seed, len(got), len(want))
		}
	}
}

func deref(d *decimal.Decimal) string {
	if d == nil {
		return "null"
	}
	return d.String()
}

func derefF(f *float64) string {
	if f == nil {
		return "null"
	}
	return fmt.Sprint(*f)
}

// TestPublish_ChangedWindowsOnly: every written row is published once as a valid market.aggregate
// event keyed by symbol; a failing publisher loses the event but not the row (best effort).
func TestPublish_ChangedWindowsOnly(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	closes(t, h, "ACME", "1", "2")
	if len(h.pub.recs) != h.store.writes {
		t.Errorf("%d events for %d writes", len(h.pub.recs), h.store.writes)
	}
	for _, r := range h.pub.recs {
		if string(r.Key) != "ACME" || r.Topic != aggregator.TopicAggregates {
			t.Errorf("record key %q topic %q", r.Key, r.Topic)
		}
		if err := h.reg.Validate("envelope.v1", r.Value); err != nil {
			t.Fatal(err)
		}
	}
	h.pub.err = errors.New("broker down")
	h.ingest(t, tick("x", "ACME", t0.Add(5*time.Minute), "3", "1", 3))
	h.settle(t)
	if v := testutil.ToFloat64(h.m.Published.WithLabelValues("error")); v == 0 {
		t.Error("publish failures are not counted")
	}
	h.row(t, "ACME", domain.Window1m, t0.Add(5*time.Minute))
}

// TestMarkDirty_BacklogFullPushesBack: past MaxDirty, MarkDirty fails, so the processor retries its
// batch without committing (backpressure) until a cycle drains the set.
func TestMarkDirty_BacklogFullPushesBack(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *aggregator.Config) { c.MaxDirty = 3 })
	h.ingest(t, tick("a", "ACME", t0, "1", "1", 1), tick("b", "ACME", t0.Add(time.Minute), "1", "1", 2)) // 3 distinct windows
	err := h.agg.MarkDirty(t.Context(), h.store.insert(tick("c", "ACME", t0.Add(2*time.Minute), "1", "1", 3)))
	if !errors.Is(err, aggregator.ErrBacklogFull) {
		t.Fatalf("MarkDirty over the cap: %v, want ErrBacklogFull", err)
	}
	h.settle(t)
	if err := h.agg.MarkDirty(t.Context(), h.store.insert(tick("c", "ACME", t0.Add(2*time.Minute), "1", "1", 3))); err != nil {
		t.Errorf("after a drain: %v", err)
	}
	if h.agg.Backlog() == 0 {
		t.Error("Backlog does not count the new marks")
	}
}

// TestRun_CyclesEveryProvisionalInterval: Run recomputes dirty windows on its interval and stops
// with its context.
func TestRun_CyclesEveryProvisionalInterval(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	clk := clock.NewFake(t0)
	h.agg = aggregator.New(aggregator.Config{ProvisionalInterval: 5 * time.Second, AllowedLateness: 30 * time.Second, MaxDirty: 10, CycleLimit: 10},
		aggregator.Deps{Store: h.store, Publisher: h.pub, Registry: h.reg, Clock: clk, Metrics: h.m})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.agg.Run(ctx) }()
	tc.WaitFor(t, func() bool { return clk.Waiters() >= 1 }, 5*time.Second) // idle, waiting for the interval
	h.ingest(t, tick("a", "ACME", t0, "1", "1", 1))
	clk.Advance(5 * time.Second)
	tc.WaitFor(t, func() bool { h.store.mu.Lock(); defer h.store.mu.Unlock(); return len(h.store.rows) == 2 }, 5*time.Second)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// TestCycle_OneFailingWindowDoesNotBlockTheOthers (05.05 review): a window that cannot be
// recomputed keeps its mark and is retried; every other window is still recomputed and cleared.
func TestCycle_OneFailingWindowDoesNotBlockTheOthers(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	bad := aggregator.Key{Symbol: "AAA", Size: domain.Window1m, Start: t0}
	h.store.failTicks = map[aggregator.Key]bool{bad: true}
	h.ingest(t, tick("a", "AAA", t0, "1", "1", 1), tick("b", "BBB", t0, "2", "1", 1))
	if _, err := h.agg.Cycle(t.Context()); err != nil {
		t.Fatalf("Cycle: %v; one bad window must not fail the cycle", err)
	}
	h.row(t, "BBB", domain.Window1m, t0)
	h.row(t, "AAA", domain.Window5m, t0) // sorted after the bad key: still recomputed
	if _, ok := h.store.dirty[bad]; !ok || len(h.store.dirty) != 1 {
		t.Errorf("dirty set %v; want only the failing window kept", h.store.dirty)
	}
	if v := testutil.ToFloat64(h.m.Written.WithLabelValues("error")); v != 1 {
		t.Errorf("aggregates{error} = %v, want 1", v)
	}
}

// TestCycle_CascadeSurvivesAFailureAfterTheChange (05.05 review): if marking the later windows
// fails, the change is retried with its cascade, so the later windows' indicators still catch up.
func TestCycle_CascadeSurvivesAFailureAfterTheChange(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	closes(t, h, "ACME", "10", "10", "10", "10", "10", "10", "10", "10")
	h.ingest(t, tick("late", "ACME", t0.Add(time.Minute+30*time.Second), "60", "1", 99)) // window 1's close: 10 → 60
	h.store.failMarks = 1                                                                // the cascade's mark fails once
	h.settle(t)
	if r := h.row(t, "ACME", domain.Window1m, t0.Add(5*time.Minute)); r.MovingAvg == nil || r.MovingAvg.String() != "20" {
		t.Errorf("window 5's moving average %v; want 20 (it reads window 1's new close)", deref(r.MovingAvg))
	}
}

// TestCycle_PublishesWhatItWroteEvenWhenStopped (05.05 review): rows written before a shutdown
// cancels the cycle are still published (they would never be published later: unchanged).
func TestCycle_PublishesWhatItWroteEvenWhenStopped(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithCancel(t.Context())
	h.store.afterUpsert = cancel
	if err := h.agg.MarkDirty(t.Context(), h.store.insert(tick("a", "ACME", t0, "1", "1", 1))); err != nil {
		t.Fatal(err)
	}
	_, _ = h.agg.Cycle(ctx)
	if h.store.writes == 0 || len(h.pub.recs) != h.store.writes {
		t.Errorf("%d rows written, %d published; want every written row published", h.store.writes, len(h.pub.recs))
	}
}

// TestMarkDirty_BacklogCountsTheStoredSetAtStart (05.05 review): after a restart with a full
// durable dirty set, the first MarkDirty already pushes back.
func TestMarkDirty_BacklogCountsTheStoredSetAtStart(t *testing.T) {
	t.Parallel()
	h := newHarness(t, func(c *aggregator.Config) { c.MaxDirty = 3 })
	for i := range 5 {
		h.store.dirty[aggregator.Key{Symbol: "OLD", Size: domain.Window1m, Start: t0.Add(time.Duration(i) * time.Minute)}] = int64(i)
	}
	err := h.agg.MarkDirty(t.Context(), h.store.insert(tick("a", "ACME", t0, "1", "1", 1)))
	if !errors.Is(err, aggregator.ErrBacklogFull) || !errors.Is(err, processor.ErrBackpressure) {
		t.Errorf("MarkDirty with 5 stored dirty windows and a cap of 3: %v; want ErrBacklogFull (a processor.ErrBackpressure)", err)
	}
}
