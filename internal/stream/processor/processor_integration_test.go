//go:build integration

package processor_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// env is one test's broker topics and database.
type env struct {
	k              *kafkatest.Broker
	ticks, invalid string
	dsn            string
	pool           *pgxpool.Pool
	kp             *kafka.Producer
	reg            *events.Registry
	now            time.Time
}

func newEnv(t *testing.T, partitions int32) *env {
	t.Helper()
	k := kafkatest.Start(t)
	db := tc.NewTimescale(t)
	if err := tc.ApplyMigrations(t, db.DSN, "marketdata"); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { kp.Close(context.Background()) })
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	return &env{k: k, ticks: k.Topic(t, partitions), invalid: k.Topic(t, 1), dsn: db.DSN, pool: pool, kp: kp, reg: reg,
		now: clock.Real{}.Now().UTC().Truncate(time.Millisecond)}
}

func (e *env) publish(t *testing.T, values ...[]byte) {
	t.Helper()
	recs := make([]*kgo.Record, len(values))
	for i, v := range values {
		recs[i] = &kgo.Record{Topic: e.ticks, Key: fmt.Appendf(nil, "k%d", i%7), Value: v}
	}
	if err := e.kp.Produce(t.Context(), recs...); err != nil {
		t.Fatal(err)
	}
}

// start runs a pipeline as group until the test ends; it returns its metrics.
func (e *env) start(t *testing.T, group string) *processor.Metrics {
	t.Helper()
	m, stop := e.startWith(t, group, e.pool)
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	return m
}

// startWith runs a pipeline as group on pool, with optional config changes, until stop (which
// returns Run's error after the consumer left the group).
func (e *env) startWith(t *testing.T, group string, pool *pgxpool.Pool, mutate ...func(*processor.Config)) (*processor.Metrics, func() error) {
	t.Helper()
	m, err := processor.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	cfg := processor.Config{Group: group, Topic: e.ticks, InvalidTopic: e.invalid, BatchSize: 500,
		BatchMaxWait: 200 * time.Millisecond, AllowedLateness: 30 * time.Second, MaxLateness: 10 * time.Minute}
	for _, f := range mutate {
		f(&cfg)
	}
	p := processor.New(cfg, processor.Deps{DLQ: e.kp, Store: processor.NewPGStore(pool, group, e.ticks, clock.Real{}.Now),
		Registry: e.reg, Clock: clock.Real{}, Metrics: m, Logger: slog.New(slog.NewTextHandler(t.Output(), nil))})
	cons, err := kafka.NewStreamConsumer(e.k.Config(), group, e.ticks, p, kafka.StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, cons) }()
	var once sync.Once
	var runErr error
	return m, func() error {
		once.Do(func() {
			cancel()
			runErr = <-done
			cons.Close()
		})
		return runErr
	}
}

func (e *env) rows(t *testing.T) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM market_ticks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestIngest_TenThousandTicksThenReplay is task 05.04 §8: 10 000 valid ticks give exactly 10 000
// rows, and replaying the same offsets (a new group from the start) inserts none and counts 10 000
// duplicates.
func TestIngest_TenThousandTicksThenReplay(t *testing.T) {
	e := newEnv(t, 3)
	const n = 10_000
	vals := make([][]byte, n)
	base := e.now.Add(-time.Hour)
	for i := range vals {
		vals[i] = tickValue(fmt.Sprintf("t-%05d", i), "SYM"+string(rune('A'+i%7)), "100.5", base.Add(time.Duration(i)*time.Millisecond), 1)
	}
	e.publish(t, vals...)

	live := e.start(t, "live")
	tc.WaitFor(t, func() bool { return testutil.ToFloat64(live.Inserted) == n }, time.Minute)
	if got := e.rows(t); got != n {
		t.Fatalf("%d rows, want %d", got, n)
	}
	if d := testutil.ToFloat64(live.Duplicates); d != 0 {
		t.Errorf("first pass counted %v duplicates", d)
	}

	replay := e.start(t, "replay")
	tc.WaitFor(t, func() bool { return testutil.ToFloat64(replay.Duplicates) == n }, time.Minute)
	if ins, got := testutil.ToFloat64(replay.Inserted), e.rows(t); ins != 0 || got != n {
		t.Errorf("replay inserted %v, %d rows; want 0 and %d", ins, got, n)
	}
	var states int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM market_ingest_state WHERE consumer_group = 'live' AND max_event_time IS NOT NULL`).Scan(&states); err != nil || states != 3 {
		t.Errorf("ingest state rows %d (%v); want one per partition", states, err)
	}
}

// TestIngest_PoisonIsRoutedAndDoesNotBlock is task 05.04 §8: malformed JSON, a schema violation,
// an unknown version and a negative price go to the DLQ with their reasons, poison at the head of
// the partition first; the valid ticks around them are stored.
func TestIngest_PoisonIsRoutedAndDoesNotBlock(t *testing.T) {
	e := newEnv(t, 1)
	at := e.now.Add(-time.Minute)
	e.publish(t,
		[]byte(`{"broken`), // head of the only partition
		tickValue("ok-1", "ACME", "10", at, 1),
		[]byte(`{"event_id":"x","event_type":"market.tick","event_version":1}`), // schema: missing envelope fields
		tickValue("ok-2", "ACME", "10", at.Add(time.Millisecond), 1),
		tickValue("v2", "ACME", "10", at, 2),
		tickValue("neg", "ACME", "-3", at, 1),
		tickValue("ok-3", "ACME", "10", at.Add(2*time.Millisecond), 1),
	)
	m := e.start(t, "g")
	tc.WaitFor(t, func() bool { return testutil.ToFloat64(m.Inserted) == 3 }, time.Minute)

	cons, err := kafka.NewConsumer(e.k.Config(), "dlq-reader", e.invalid)
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	reasons := map[int64]string{}
	deadline, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for len(reasons) < 4 && deadline.Err() == nil {
		recs, err := cons.Poll(deadline, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs {
			reason, p := dlqPayload(t, r)
			reasons[int64(p["source_offset"].(float64))] = reason
		}
	}
	want := map[int64]string{0: "bad_json", 2: "schema_invalid", 4: "unknown_version", 5: "schema_invalid"}
	if fmt.Sprint(reasons) != fmt.Sprint(want) {
		t.Errorf("DLQ reasons by offset %v, want %v", reasons, want)
	}
	if got := e.rows(t); got != 3 {
		t.Errorf("%d rows, want the 3 valid ticks", got)
	}
}

// TestPGStore_KeepsRawAndNeverMovesStateBack: FF_STREAM_KEEP_RAW's raw column round-trips, and a
// replayed (older) batch does not move a partition's ingest state backwards.
func TestPGStore_KeepsRawAndNeverMovesStateBack(t *testing.T) {
	e := newEnv(t, 1)
	store := processor.NewPGStore(e.pool, "g", "topic", clock.Real{}.Now)
	at := e.now.Add(-time.Minute)
	reg := e.reg
	tk, reason, _ := processor.Decode(reg, tickValue("raw-1", "ACME", "1.5", at, 1), e.now)
	if reason != "" {
		t.Fatal(reason)
	}
	row := processor.Row{Tick: tk, Offset: 7, Raw: tickValue("raw-1", "ACME", "1.5", at, 1)}
	if _, err := store.Persist(t.Context(), []processor.Row{row}, []processor.PartitionState{{LastOffset: 7, MaxEventTime: at}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Persist(t.Context(), nil, []processor.PartitionState{{LastOffset: 3, MaxEventTime: at.Add(-time.Hour)}}); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := e.pool.QueryRow(t.Context(), `SELECT raw->'payload'->>'event_id' FROM market_ticks WHERE event_id = 'raw-1'`).Scan(&id); err != nil || id != "raw-1" {
		t.Errorf("raw payload event_id %q (%v)", id, err)
	}
	states, err := store.States(t.Context())
	if st := states[0]; err != nil || !st.MaxEventTime.Equal(at) || st.LastOffset != 7 {
		t.Errorf("states %v (%v); want partition 0 at offset 7 and %s", states, err, at)
	}
}
