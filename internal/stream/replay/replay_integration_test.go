//go:build integration

package replay_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/internal/stream/replay"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

const seed = 20261201 // the dataset's; printed on failure

// env is one test's broker, ticks topic and producer.
type env struct {
	k              *kafkatest.Broker
	topic, invalid string
	kp             *kafka.Producer
	adm            *kadm.Client
	reg            *events.Registry
}

func newEnv(t *testing.T, partitions int32) *env {
	t.Helper()
	k := kafkatest.Start(t)
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { kp.Close(context.Background()) })
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(adm.Close)
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	return &env{k: k, topic: k.Topic(t, partitions), invalid: k.Topic(t, 1), kp: kp, adm: adm, reg: reg}
}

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

func tickRecord(topic, id, sym string, at time.Time, price string) *kgo.Record {
	v := fmt.Appendf(nil, `{"event_id":%q,"event_type":"market.tick","event_version":1,"occurred_at":%q,"producer":"t","correlation_id":"c","aggregate_id":%q,`+
		`"payload":{"event_id":%q,"symbol":%q,"event_time":%q,"price":%s,"size":3,"source":"synthetic","sequence":1}}`,
		id, at.Format(time.RFC3339Nano), sym, id, sym, at.Format(time.RFC3339Nano), price)
	// The record time is when it was produced: shortly after the event.
	return &kgo.Record{Topic: topic, Key: []byte(sym), Value: v, Timestamp: at.Add(time.Second)}
}

// dataset is n ticks a symbol from base, two seconds apart, slightly out of order (never late),
// with duplicates every 37th tick and invalid records every 101st: what a live run sees.
func dataset(topic string, base time.Time, n int, symbols ...string) (recs []*kgo.Record, invalid int) {
	rnd := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // G404: seeded, reproducible test data, not security
	for _, sym := range symbols {
		for i := range n {
			at := base.Add(time.Duration(2*i)*time.Second + time.Duration(rnd.IntN(5))*time.Second)
			r := tickRecord(topic, fmt.Sprintf("%s-%d", sym, i), sym, at, fmt.Sprintf("%d.%02d", 100+rnd.IntN(10), rnd.IntN(100)))
			recs = append(recs, r)
			if i%37 == 0 {
				dup := *r // a producer retry: the same record again
				recs = append(recs, &dup)
			}
			if i%101 == 0 {
				recs = append(recs, &kgo.Record{Topic: topic, Key: []byte(sym), Value: []byte("{not json"), Timestamp: at})
				invalid++
			}
		}
	}
	return recs, invalid
}

// produce writes recs with their historical record timestamps. kafka.Producer cannot: its
// delivery timeout counts from the record timestamp, so a back-dated record expires at once.
func (e *env) produce(t *testing.T, recs []*kgo.Record) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(t.Context(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func service(e *env, pool *pgxpool.Pool, rate int) *replay.Service {
	return replay.New(replay.Config{
		Topic: e.topic, InvalidTopic: e.invalid,
		Pipeline: processor.Config{BatchSize: 500, BatchMaxWait: 100 * time.Millisecond, AllowedLateness: 30 * time.Second,
			MaxLateness: 10 * time.Minute, CommitInterval: 100 * time.Millisecond, ShutdownTimeout: 30 * time.Second},
		Aggregator:      aggregator.Config{ProvisionalInterval: 200 * time.Millisecond, AllowedLateness: 30 * time.Second, MaxDirty: 100_000},
		MaxEventsPerSec: rate, StatusPoll: 100 * time.Millisecond,
	}, replay.Deps{Pool: pool, Kafka: e.k.Config(), Registry: e.reg, Clock: clock.Real{}})
}

func newAggregator(t *testing.T, pool *pgxpool.Pool, reg *events.Registry) *aggregator.Aggregator {
	t.Helper()
	m, err := aggregator.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return aggregator.New(aggregator.Config{ProvisionalInterval: 200 * time.Millisecond, AllowedLateness: 30 * time.Second, MaxDirty: 100_000},
		aggregator.Deps{Store: aggregator.NewPGStore(pool), Registry: reg, Clock: clock.Real{}, Metrics: m})
}

// settle recomputes until nothing is left to do.
func settle(t *testing.T, pool *pgxpool.Pool, reg *events.Registry) {
	t.Helper()
	agg := newAggregator(t, pool, reg)
	for range 1000 {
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

// startLive runs the live processor and aggregator as group on pool; wait blocks until the group
// has committed the topic's end, then stops them.
func startLive(t *testing.T, e *env, pool *pgxpool.Pool, group string) (wait func()) {
	t.Helper()
	pm, _ := processor.NewMetrics(obs.NewRegistry())
	agg := newAggregator(t, pool, e.reg)
	p := processor.New(processor.Config{Group: group, Topic: e.topic, InvalidTopic: e.invalid, BatchSize: 500, BatchMaxWait: 100 * time.Millisecond,
		AllowedLateness: 30 * time.Second, MaxLateness: 10 * time.Minute, CommitInterval: 100 * time.Millisecond},
		processor.Deps{DLQ: e.kp, Store: processor.NewPGStore(pool, group, e.topic, clock.Real{}.Now), Sink: agg, Backlog: agg.Backlog,
			Registry: e.reg, Clock: clock.Real{}, Metrics: pm})
	cons, err := kafka.NewStreamConsumer(e.k.Config(), group, e.topic, p, kafka.StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = p.Run(ctx, cons) })
	wg.Go(func() { _ = agg.Run(ctx) })
	return func() {
		end := e.offsets(t, "")
		tc.WaitFor(t, func() bool {
			got, err := e.committed(t.Context(), group) // the group's coordinator may still be loading
			return err == nil && caughtUp(got, end)
		}, 2*time.Minute)
		cancel()
		wg.Wait()
		cons.Close()
	}
}

// offsets returns the topic's end offsets (group ""), or group's committed offsets.
func (e *env) offsets(t *testing.T, group string) map[int32]int64 {
	t.Helper()
	out := map[int32]int64{}
	if group == "" {
		l, err := e.adm.ListEndOffsets(t.Context(), e.topic)
		if err != nil {
			t.Fatal(err)
		}
		l.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
		return out
	}
	var err error
	tc.WaitFor(t, func() bool { out, err = e.committed(t.Context(), group); return err == nil }, 30*time.Second)
	return out
}

// caughtUp reports whether committed reaches end on every partition (an empty partition has no
// commit: missing is 0).
func caughtUp(committed, end map[int32]int64) bool {
	for p, o := range end {
		if committed[p] != o {
			return false
		}
	}
	return true
}

// committed returns group's committed offsets of the topic.
func (e *env) committed(ctx context.Context, group string) (map[int32]int64, error) {
	r, err := e.adm.FetchOffsets(ctx, group)
	if err == nil {
		err = r.Error()
	}
	if err != nil {
		return nil, err
	}
	out := map[int32]int64{}
	for _, o := range r.Offsets()[e.topic] {
		out[o.Partition] = o.At
	}
	return out, nil
}

// hash is the canonical dump of market_aggregates without bookkeeping columns (version,
// last_updated_at), in key order.
func hash(t *testing.T, pool *pgxpool.Pool) (string, int) {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT symbol, window_size, window_start, open, high, low, close, volume, vwap, event_count,
		moving_avg, volatility, anomaly, status, input_hash FROM market_aggregates ORDER BY 1, 2, 3 LIMIT 1000000`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	h, n := sha256.New(), 0
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		_, _ = fmt.Fprintln(h, vals...)
		n++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil)), n
}

func run(t *testing.T, s *replay.Service, spec replay.Spec) replay.Job {
	t.Helper()
	if _, err := s.Submit(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	j, err := s.Run(t.Context(), spec.ID)
	if err != nil {
		t.Fatalf("Run %s: %v (job %+v)", spec.ID, err, j)
	}
	return j
}

func from(o int64) *int64 { return &o }

func recentBase() time.Time {
	return clock.Real{}.Now().UTC().Truncate(time.Minute).Add(-2 * time.Hour)
}

// TestReplay_DeterministicIntoAFreshDatabase (task 05.07 §5, §8): replaying the whole offset range
// into a fresh database gives the same market_aggregates, by canonical hash, as the live run.
func TestReplay_DeterministicIntoAFreshDatabase(t *testing.T) {
	e := newEnv(t, 3)
	recs, invalid := dataset(e.topic, recentBase(), 150, "ACME", "BETA", "GAMA", "DLTA")
	e.produce(t, recs)
	live := newDB(t)
	startLive(t, e, live, "live")()
	settle(t, live, e.reg)
	want, n := hash(t, live)
	if n == 0 {
		t.Fatal("the live run wrote no aggregates")
	}

	fresh := newDB(t)
	j := run(t, service(e, fresh, 100_000), replay.Spec{ID: "det", Mode: replay.ModeOffset, FromOffset: from(0)})
	if j.Status != replay.StatusSucceeded || j.EventsRead != int64(len(recs)) || j.Progress.DLQSuppressed != int64(invalid) {
		t.Fatalf("job %+v; want succeeded, %d read, %d DLQ suppressed (seed %d)", j, len(recs), invalid, seed)
	}
	if got, m := hash(t, fresh); got != want {
		t.Fatalf("replay hash %s (%d rows) != live %s (%d rows) (seed %d)", got, m, want, n, seed)
	}
}

// TestReplay_ConcurrentWithLiveMatchesLiveAlone (§8): a replay of the whole range while the live
// processor consumes it leaves the same aggregates as live alone, and touches no group offsets:
// the live group's are its own, and the replay group has none.
func TestReplay_ConcurrentWithLiveMatchesLiveAlone(t *testing.T) {
	e := newEnv(t, 3)
	recs, _ := dataset(e.topic, recentBase(), 120, "ACME", "BETA", "GAMA")
	e.produce(t, recs)
	alone := newDB(t)
	startLive(t, e, alone, "live-alone")()
	settle(t, alone, e.reg)
	want, _ := hash(t, alone)

	both := newDB(t)
	wait := startLive(t, e, both, "live-both")
	j := run(t, service(e, both, 2_000), replay.Spec{ID: "concurrent", Mode: replay.ModeOffset, FromOffset: from(0)})
	wait()
	settle(t, both, e.reg)
	if j.Status != replay.StatusSucceeded {
		t.Fatalf("job %+v", j)
	}
	if got, _ := hash(t, both); got != want {
		t.Fatalf("live+replay hash %s != live alone %s (seed %d)", got, want, seed)
	}
	if got := e.offsets(t, "flowforge-replay-concurrent"); len(got) != 0 {
		t.Errorf("the replay group committed offsets: %v", got)
	}
	if got, end := e.offsets(t, "live-both"), e.offsets(t, ""); !caughtUp(got, end) {
		t.Errorf("live group offsets %v; want the end %v", got, end)
	}
}

// TestReplay_ModesCountEvents (§8): offset, partition subset, timestamp, symbol subset, time
// range and dry run each read and write the expected number of events.
func TestReplay_ModesCountEvents(t *testing.T) {
	e := newEnv(t, 2)
	b1, b2 := recentBase(), recentBase().Add(time.Hour)
	var first, second []*kgo.Record
	for i := range 40 {
		first = append(first, tickRecord(e.topic, fmt.Sprintf("a%d", i), "ACME", b1.Add(time.Duration(i)*time.Second), "10"))
		second = append(second, tickRecord(e.topic, fmt.Sprintf("b%d", i), []string{"ACME", "BETA"}[i%2], b2.Add(time.Duration(i)*time.Second), "11"))
	}
	e.produce(t, first)
	e.produce(t, second)
	end := e.offsets(t, "")
	pool := newDB(t)
	s := service(e, pool, 100_000)
	all := int64(len(first) + len(second))
	cases := []struct {
		spec          replay.Spec
		read, written int64
	}{
		{replay.Spec{ID: "offset", Mode: replay.ModeOffset, FromOffset: from(0)}, all, all},
		{replay.Spec{ID: "partition", Mode: replay.ModeOffset, FromOffset: from(2), Partitions: []int32{1}}, end[1] - 2, end[1] - 2},
		{replay.Spec{ID: "timestamp", Mode: replay.ModeTimestamp, FromTime: b1.Add(30 * time.Minute)}, 40, 40},
		{replay.Spec{ID: "symbols", Mode: replay.ModeOffset, FromOffset: from(0), Symbols: []string{"BETA"}}, all, 20},
		// Reading starts at the first record produced at or after from - 5 s (MaxFutureSkew): the
		// records are produced a second after their tick, so the first batch's ticks 4.. on.
		{replay.Spec{ID: "range", Mode: replay.ModeTimeRange, FromTime: b1.Add(10 * time.Second), ToTime: b1.Add(25 * time.Second)}, all - 4, 15},
		{replay.Spec{ID: "range-symbol", Mode: replay.ModeTimeRange, FromTime: b2, ToTime: b2.Add(10 * time.Second), Symbols: []string{"ACME"}}, 40, 5},
		{replay.Spec{ID: "dry", Mode: replay.ModeTimestamp, FromTime: b1.Add(30 * time.Minute), DryRun: true}, 40, 0},
	}
	for _, c := range cases {
		j := run(t, s, c.spec)
		if j.Status != replay.StatusSucceeded || j.EventsRead != c.read || j.EventsWritten != c.written {
			t.Errorf("%s: %s, read %d, written %d; want succeeded, %d, %d", c.spec.ID, j.Status, j.EventsRead, j.EventsWritten, c.read, c.written)
		}
	}
	var stored int64
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM market_ticks`).Scan(&stored); err != nil || stored != all {
		t.Errorf("stored %d ticks (%v); want %d, every one once", stored, err, all)
	}
	var left int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM market_ingest_state WHERE consumer_group LIKE 'flowforge-replay-%'`).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d replay watermark rows left (%v); want 0", left, err)
	}
}

// TestReplay_CancelStopsPromptlyAndLeavesWindowsConsistent (§8): a cancel mid-run stops the job
// within seconds, as cancelled; after a recompute every stored tick's window agrees with the ticks.
func TestReplay_CancelStopsPromptlyAndLeavesWindowsConsistent(t *testing.T) {
	e := newEnv(t, 2)
	recs, _ := dataset(e.topic, recentBase(), 400, "ACME", "BETA")
	e.produce(t, recs)
	pool := newDB(t)
	s := service(e, pool, 200) // about 4 s of records
	spec := replay.Spec{ID: "cancel", Mode: replay.ModeOffset, FromOffset: from(0)}
	if _, err := s.Submit(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	type result struct {
		j   replay.Job
		err error
	}
	done := make(chan result, 1)
	go func() { j, err := s.Run(t.Context(), spec.ID); done <- result{j, err} }()
	tc.WaitFor(t, func() bool { j, err := s.Get(t.Context(), spec.ID); return err == nil && j.EventsWritten > 0 }, time.Minute)
	if _, err := s.Cancel(t.Context(), spec.ID); err != nil {
		t.Fatal(err)
	}
	var r result
	select {
	case r = <-done:
	case <-clock.Real{}.After(15 * time.Second):
		t.Fatal("Run did not stop within 15 s of the cancel")
	}
	if r.err != nil || r.j.Status != replay.StatusCancelled || r.j.EventsRead >= int64(len(recs)) {
		t.Fatalf("Run = %+v, %v; want cancelled part way", r.j, r.err)
	}
	settle(t, pool, e.reg)
	for _, q := range []string{
		`SELECT count(*) FROM market_dirty_windows`,
		`SELECT count(*) FROM market_aggregates a WHERE window_size = '1m' AND event_count <> (SELECT count(*) FROM market_ticks t
			WHERE t.symbol = a.symbol AND t.event_time >= a.window_start AND t.event_time < a.window_start + interval '1 minute')`,
		`SELECT count(*) FROM market_ticks t WHERE NOT EXISTS (SELECT 1 FROM market_aggregates a
			WHERE a.symbol = t.symbol AND a.window_size = '1m' AND a.window_start = date_trunc('minute', t.event_time))`,
	} {
		var n int
		if err := pool.QueryRow(t.Context(), q).Scan(&n); err != nil || n != 0 {
			t.Errorf("%d inconsistent rows (%v): %s", n, err, q)
		}
	}
}

// TestReplay_ExpiredRangeFailsFastAndSubmitIsIdempotent (§8): a range older than what the topic
// retains fails at once with a message pointing at the file source; re-submitting an id returns
// the same job, and a different spec under it is refused.
func TestReplay_ExpiredRangeFailsFastAndSubmitIsIdempotent(t *testing.T) {
	e := newEnv(t, 1)
	var recs []*kgo.Record
	for i := range 10 {
		recs = append(recs, tickRecord(e.topic, fmt.Sprintf("x%d", i), "ACME", recentBase().Add(time.Duration(i)*time.Second), "10"))
	}
	e.produce(t, recs)
	var del kadm.Offsets
	del.Add(kadm.Offset{Topic: e.topic, Partition: 0, At: 5})
	if _, err := e.adm.DeleteRecords(t.Context(), del); err != nil {
		t.Fatal(err)
	}
	s := service(e, newDB(t), 1000)
	start := clock.Real{}.Now()
	spec := replay.Spec{ID: "expired", Mode: replay.ModeOffset, FromOffset: from(0)}
	if _, err := s.Submit(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	j, err := s.Run(t.Context(), spec.ID)
	if !errors.Is(err, replay.ErrExpired) || j.Status != replay.StatusFailed || !strings.Contains(j.Error, "file source") {
		t.Fatalf("Run = %+v, %v; want failed with ErrExpired", j, err)
	}
	if d := (clock.Real{}).Now().Sub(start); d > 10*time.Second {
		t.Errorf("took %s to fail", d)
	}
	// By time, records deleted early (the DeleteRecords above): retention.ms still covers the start.
	early := replay.Spec{ID: "expired-early", Mode: replay.ModeTimestamp, FromTime: recentBase().Add(-time.Minute)}
	if _, err := s.Submit(t.Context(), early); err != nil {
		t.Fatal(err)
	}
	if j, err := s.Run(t.Context(), early.ID); !errors.Is(err, replay.ErrExpired) || j.Status != replay.StatusFailed {
		t.Errorf("Run after early deletion = %+v, %v; want failed with ErrExpired", j, err)
	}
	// By time: the topic keeps one hour; two hours ago is gone.
	old := replay.Spec{ID: "expired-time", Mode: replay.ModeTimestamp, FromTime: clock.Real{}.Now().Add(-2 * time.Hour)}
	if _, err := e.adm.AlterTopicConfigs(t.Context(), []kadm.AlterConfig{{Name: "retention.ms", Value: ptr("3600000")}}, e.topic); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	if j, err := s.Run(t.Context(), old.ID); !errors.Is(err, replay.ErrExpired) || j.Status != replay.StatusFailed {
		t.Errorf("Run by time = %+v, %v; want failed with ErrExpired", j, err)
	}

	// Idempotency: the same spec returns the same job, unchanged (and Run does not redo it).
	again, err := s.Submit(t.Context(), spec)
	if err != nil || again.Status != replay.StatusFailed || !again.CreatedAt.Equal(j.CreatedAt) {
		t.Errorf("re-submit = %+v, %v; want the existing failed job", again, err)
	}
	if rj, err := s.Run(t.Context(), spec.ID); err != nil || rj.Status != replay.StatusFailed {
		t.Errorf("re-run = %+v, %v; want the finished job unchanged", rj, err)
	}
	other := spec
	other.FromOffset = from(6)
	if _, err := s.Submit(t.Context(), other); !errors.Is(err, replay.ErrIDConflict) {
		t.Errorf("submit of a different spec under the same id = %v; want ErrIDConflict", err)
	}
}

func ptr[T any](v T) *T { return &v }
