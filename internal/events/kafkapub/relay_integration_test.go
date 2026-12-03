//go:build integration

package kafkapub_test

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	wfevents "github.com/daishakpatel/flowforge/internal/events"
	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
	"github.com/daishakpatel/flowforge/internal/ids"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/outbox"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/scheduler"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
	"github.com/daishakpatel/flowforge/internal/workflow/statemachine"
)

// relayEnv is one test's database, topics and relay over a real Kafka publisher.
type relayEnv struct {
	k                   *kafkatest.Broker
	pool                *pgxpool.Pool
	tm                  *pg.TxManager
	rec                 *wfevents.Recorder
	runTopic, task, dlq string
	relay               *outbox.RelayLoop
	metrics             *outbox.Metrics
}

func newRelayEnv(t *testing.T, opts ...kgo.Opt) *relayEnv {
	t.Helper()
	k := kafkatest.Start(t)
	db := tc.NewFlowforgeDB(t)
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	prod, err := kafkapub.NewProducer(k.Config(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { prod.Close(context.Background()) })
	m, err := outbox.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	e := &relayEnv{k: k, pool: pool, tm: pg.NewTxManager(pool, clock.Real{}, nil), metrics: m,
		rec:      wfevents.NewRecorder(clock.Real{}, ids.NewGenerator(clock.Real{}, crand.Reader), "test"),
		runTopic: k.Topic(t, 3), task: k.Topic(t, 3), dlq: k.Topic(t, 1)}
	e.relay = &outbox.RelayLoop{DB: pool, Tx: e.tm, Cluster: pg.ClusterRepo{}, Outbox: pg.OutboxRepo{}, Failures: pg.OutboxRepo{},
		Publisher: newPublisher(t, prod), Clock: clock.Real{}, MaxAttempts: 2, DLQTopic: e.dlq, Metrics: m}
	return e
}

// record records n rounds of a run event and a task event for each run the production way, then
// points their rows at the test's own topics.
func (e *relayEnv) record(t *testing.T, n int, runs ...string) {
	t.Helper()
	err := e.tm.WithTx(t.Context(), pgx.TxOptions{}, func(tx pgx.Tx) error {
		for i := range n {
			for _, run := range runs {
				for _, ev := range []wfevents.Event{
					wfevents.NewRunEvent(statemachine.EventRunStarted, wfevents.RunPayload{RunID: run, DefinitionID: "wf_1", Status: model.RunRunning}),
					wfevents.NewTaskEvent(statemachine.EventTaskQueued, wfevents.TaskPayload{RunID: run, TaskID: fmt.Sprintf("task_%d", i), TaskKey: "k", Status: model.TaskQueued}),
				} {
					if err := e.rec.Record(t.Context(), tx, ev); err != nil {
						return err
					}
				}
			}
		}
		_, err := tx.Exec(t.Context(), `UPDATE outbox SET topic = CASE topic WHEN 'flowforge.workflow-events' THEN $1 WHEN 'flowforge.task-events' THEN $2 ELSE topic END`, e.runTopic, e.task)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

// row is an outbox row as the tests check it.
type row struct {
	ID                  int64
	EventID, Topic, Key string
	Attempts            int
	LastError           *string
	Published, Dead     bool
}

func (e *relayEnv) rows(t *testing.T) []row {
	t.Helper()
	q, err := e.pool.Query(t.Context(), `SELECT id, event_id, topic, key, attempts, last_error, published_at IS NOT NULL, dead_at IS NOT NULL FROM outbox ORDER BY id LIMIT 10000`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(q, pgx.RowToStructByPos[row])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// read returns every record of topic up to its end offsets now, each partition in order.
func (e *relayEnv) read(t *testing.T, topic string) []*kgo.Record {
	t.Helper()
	adm, err := kafka.NewAdmin(e.k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	ends, err := adm.ListEndOffsets(t.Context(), topic)
	if err != nil {
		t.Fatal(err)
	}
	starts, want := map[int32]int64{}, 0
	for p, o := range ends[topic] {
		starts[p] = 0
		want += int(o.Offset)
	}
	cons, err := kafka.NewPartitionReader(e.k.Config(), topic, starts)
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var out []*kgo.Record
	for len(out) < want {
		recs, err := cons.Poll(ctx, 0)
		if err != nil || ctx.Err() != nil {
			t.Fatalf("read %s: %d of %d records, %v", topic, len(out), want, errors.Join(err, ctx.Err()))
		}
		out = append(out, recs...)
	}
	return out
}

// checkDelivered asserts that, deduplicated on event_id as a consumer would, the topics hold
// exactly the non-dead rows: each on its row's topic, keyed by its run, each run's events in
// outbox order. It returns how many duplicates were dropped.
func (e *relayEnv) checkDelivered(t *testing.T) int64 {
	t.Helper()
	d := kafkapub.NewDeduper(100_000)
	for _, topic := range []string{e.runTopic, e.task} {
		got, want := map[string][]string{}, map[string][]string{}
		for _, r := range e.read(t, topic) {
			id, _ := kafka.Header(r, outbox.HeaderEventID)
			if !d.Seen(id) {
				got[string(r.Key)] = append(got[string(r.Key)], id)
			}
		}
		for _, r := range e.rows(t) {
			if r.Topic == topic && !r.Dead {
				want[r.Key] = append(want[r.Key], r.EventID)
			}
		}
		for key := range want {
			if !slices.Equal(got[key], want[key]) {
				t.Errorf("%s, %s: delivered %v; want %v in order", topic, key, got[key], want[key])
			}
		}
		if len(got) != len(want) {
			t.Errorf("%s holds keys of %d runs; want %d", topic, len(got), len(want))
		}
	}
	return d.Duplicates()
}

func TestRelayKafka_PublishesEveryEventOnItsTopicInRunOrder(t *testing.T) {
	t.Parallel()
	e := newRelayEnv(t)
	e.record(t, 50, "run_a", "run_b", "run_c")
	if err := e.relay.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil {
		t.Fatal(err)
	}
	if dups := e.checkDelivered(t); dups != 0 {
		t.Errorf("%d duplicates without a failure", dups)
	}
	for _, r := range e.rows(t) {
		if !r.Published || r.Dead || r.Attempts != 0 {
			t.Fatalf("row %+v; want published on the first attempt", r)
		}
	}
}

// crashTx fails the second transaction, the mark: the relay dies after publishing.
type crashTx struct {
	persistence.TxManager
	mu    sync.Mutex
	calls int
}

var errCrash = errors.New("crash before the mark")

func (c *crashTx) WithTx(ctx context.Context, o pgx.TxOptions, fn func(pgx.Tx) error) error {
	c.mu.Lock()
	c.calls++
	crash := c.calls == 2
	c.mu.Unlock()
	if crash {
		return errCrash
	}
	return c.TxManager.WithTx(ctx, o, fn)
}

// TestRelayKafka_CrashAfterPublishDuplicatesButLosesNothing (task 05.08 §8): the batch reaches
// Kafka, the relay dies before marking it, and a restarted relay publishes it again; deduping on
// event_id leaves every event once, each run in order.
func TestRelayKafka_CrashAfterPublishDuplicatesButLosesNothing(t *testing.T) {
	t.Parallel()
	e := newRelayEnv(t)
	e.record(t, 20, "run_a", "run_b")
	e.relay.Tx = &crashTx{TxManager: e.tm}
	if err := e.relay.Once(t.Context(), scheduler.AlwaysLeader{}); !errors.Is(err, errCrash) {
		t.Fatalf("crash pass: %v", err)
	}
	for _, r := range e.rows(t) {
		if r.Published {
			t.Fatalf("row %+v marked by the crashed pass", r)
		}
	}
	e.relay.Tx = e.tm
	if err := e.relay.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil {
		t.Fatal(err)
	}
	if dups := e.checkDelivered(t); dups != 80 {
		t.Errorf("%d duplicates; want all 80 events published twice", dups)
	}
}

// flakyNet dials Kafka, and can cut every connection and refuse new ones (an outage).
type flakyNet struct {
	mu    sync.Mutex
	down  bool
	conns map[net.Conn]struct{}
}

func (f *flakyNet) dial(ctx context.Context, network, host string) (net.Conn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return nil, errors.New("kafka is down")
	}
	c, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, host)
	if err == nil {
		f.conns[c] = struct{}{}
	}
	return c, err
}

func (f *flakyNet) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
	for c := range f.conns {
		_ = c.Close() // cut mid-flight; a conn the client closed already is fine
		delete(f.conns, c)
	}
}

// TestRelayKafka_OutageGrowsTheBacklogThenDrains (§8): with Kafka unreachable, each pass ends
// within the publish timeout, events go on being recorded (state changes do not depend on Kafka)
// and the backlog shows; nothing is dead-lettered however many attempts fail. Once Kafka is back
// the same producer drains everything, in order.
func TestRelayKafka_OutageGrowsTheBacklogThenDrains(t *testing.T) {
	t.Parallel()
	f := &flakyNet{conns: map[net.Conn]struct{}{}}
	e := newRelayEnv(t, kgo.Dialer(f.dial))
	e.relay.PublishTimeout = time.Second
	e.record(t, 5, "run_a", "run_b")
	if err := e.relay.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil {
		t.Fatal(err)
	}
	f.setDown(true)
	for pass := 1; pass <= 4; pass++ { // MaxAttempts is 2
		e.record(t, 5, "run_a", "run_b")
		start := clock.Real{}.Now()
		if err := e.relay.Once(t.Context(), scheduler.AlwaysLeader{}); err == nil {
			t.Fatal("a pass succeeded during the outage")
		}
		if d := (clock.Real{}).Now().Sub(start); d > 5*time.Second {
			t.Fatalf("pass %d took %s; the publish timeout is 1s", pass, d)
		}
		if got := promtest.ToFloat64(e.metrics.Backlog); got != float64(20*pass) {
			t.Fatalf("pass %d: backlog %v; want %d", pass, got, 20*pass)
		}
	}
	if got := promtest.ToFloat64(e.metrics.OldestAge); got <= 0 {
		t.Errorf("oldest age %v; want > 0", got)
	}
	f.setDown(false)
	tc.WaitFor(t, func() bool {
		return e.relay.Once(t.Context(), scheduler.AlwaysLeader{}) == nil
	}, time.Minute)
	e.checkDelivered(t)
	for _, r := range e.rows(t) {
		if !r.Published || r.Dead {
			t.Fatalf("row %+v after recovery; want published, not dead", r)
		}
	}
	if got := promtest.ToFloat64(e.metrics.Backlog); got != 0 {
		t.Errorf("backlog %v after recovery", got)
	}
}

// TestRelayKafka_PermanentFailureIsDeadLetteredAndHoldsOnlyItsRun (§8): run A's corrupt event
// holds back A's later events (head of line) but not run B's; after MaxAttempts it is in the DLQ
// topic and dead, and A's later events follow.
func TestRelayKafka_PermanentFailureIsDeadLetteredAndHoldsOnlyItsRun(t *testing.T) {
	t.Parallel()
	e := newRelayEnv(t)
	e.record(t, 3, "run_a", "run_b")
	bad := e.rows(t)[4] // run_a's second run event (rows alternate run_a ×2, run_b ×2)
	if bad.Key != "run_a" {
		t.Fatalf("row %+v is not run_a's", bad)
	}
	if _, err := e.pool.Exec(t.Context(), `UPDATE outbox SET envelope = jsonb_set(envelope, '{event_type}', '"run.exploded"') WHERE id = $1`, bad.ID); err != nil {
		t.Fatal(err)
	}
	if err := e.relay.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil {
		t.Fatalf("run B was delivered, so the pass does not back off: %v", err)
	}
	for _, r := range e.rows(t) {
		want := r.Key == "run_b" || r.ID < bad.ID // A is held from the bad row on
		wantAttempts := 0
		if r.ID == bad.ID {
			wantAttempts = 1
		}
		if r.Published != want || r.Dead || r.Attempts != wantAttempts {
			t.Errorf("after pass 1: row %+v; want published=%v, %d attempts", r, want, wantAttempts)
		}
	}
	_ = e.relay.Once(t.Context(), scheduler.AlwaysLeader{}) // attempt 2 of 2: dead-lettered
	if err := e.relay.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil {
		t.Fatalf("after the dead letter: %v", err)
	}
	for _, r := range e.rows(t) {
		if !r.Published || r.Dead != (r.ID == bad.ID) || (r.Dead && (r.Attempts != 2 || r.LastError == nil)) {
			t.Errorf("at the end: row %+v", r)
		}
	}
	e.checkDelivered(t)
	dlq := e.read(t, e.dlq)
	if len(dlq) != 1 {
		t.Fatalf("%d dead letters; want 1", len(dlq))
	}
	id, _ := kafka.Header(dlq[0], outbox.HeaderEventID)
	src, _ := kafka.Header(dlq[0], outbox.HeaderSourceTopic)
	if id != bad.EventID || src != e.runTopic || string(dlq[0].Key) != "run_a" || len(dlq[0].Value) == 0 {
		t.Errorf("dead letter event_id %s source %s key %s; want %s, %s, run_a", id, src, dlq[0].Key, bad.EventID, e.runTopic)
	}
	if got := promtest.ToFloat64(e.metrics.DeadLetters); got != 1 {
		t.Errorf("dead letters metric %v", got)
	}
}
