package processor_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

func TestMain(m *testing.M) { tc.LeakCheck(m) }

var now = time.Date(2026, 11, 2, 14, 30, 0, 0, time.UTC)

// tickValue is a market.tick envelope, as flowforge-producer writes it.
func tickValue(id, symbol, price string, at time.Time, version int) []byte {
	return fmt.Appendf(nil, `{"event_id":%q,"event_type":"market.tick","event_version":%d,"occurred_at":%q,"producer":"p",`+
		`"correlation_id":%q,"aggregate_id":%q,"payload":{"event_id":%q,"symbol":%q,"event_time":%q,"price":%s,"size":10,"source":"synthetic","sequence":1}}`,
		id, version, at.Format(time.RFC3339Nano), symbol, symbol, id, symbol, at.Format(time.RFC3339Nano), price)
}

func rec(partition int32, offset int64, value []byte) *kgo.Record {
	return &kgo.Record{Topic: "market.ticks", Partition: partition, Offset: offset, Value: value}
}

// fakeConsumer hands out its batches one per Poll, then blocks until ctx ends.
type fakeConsumer struct {
	mu      sync.Mutex
	batches [][]*kgo.Record
	offsets map[int32]int64 // committed next offsets
	before  func(batch int) // runs before handing out batch i (0-based), if set
	polled  int
	idle    bool // every batch handed out and Poll called again: the fetch handed the last one on
	pauses  int
	resumes int
}

func (f *fakeConsumer) Poll(ctx context.Context, _ int) ([]*kgo.Record, error) {
	f.mu.Lock()
	if len(f.batches) > 0 {
		b := f.batches[0]
		f.batches = f.batches[1:]
		i := f.polled
		f.polled++
		f.mu.Unlock()
		if f.before != nil {
			f.before(i)
		}
		return b, nil
	}
	f.idle = true
	f.mu.Unlock()
	<-ctx.Done()
	return nil, nil
}

func (f *fakeConsumer) CommitOffsets(ctx context.Context, next map[int32]int64) error {
	if err := ctx.Err(); err != nil { // like CommitOffsetsSync with a done context
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offsets == nil {
		f.offsets = map[int32]int64{}
	}
	for p, o := range next {
		if o < f.offsets[p] {
			return fmt.Errorf("commit moved partition %d backwards: %d → %d", p, f.offsets[p], o)
		}
		f.offsets[p] = o
	}
	return nil
}

func (f *fakeConsumer) PauseFetch()  { f.mu.Lock(); f.pauses++; f.mu.Unlock() }
func (f *fakeConsumer) ResumeFetch() { f.mu.Lock(); f.resumes++; f.mu.Unlock() }

// count is how many records are committed: the tests' offsets start at 0 and are contiguous per
// partition, so the sum of the committed next offsets.
func (f *fakeConsumer) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := int64(0)
	for _, o := range f.offsets {
		n += o
	}
	return int(n)
}

type fakeDLQ struct {
	mu    sync.Mutex
	recs  []*kgo.Record
	fails int // fail this many Produce calls first
	calls int
}

func (f *fakeDLQ) Produce(_ context.Context, recs ...*kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.fails > 0 {
		f.fails--
		return errors.New("kafka paused")
	}
	f.recs = append(f.recs, recs...)
	return nil
}

// fakeStore dedupes on (event id, event time) like market_ticks.
type fakeStore struct {
	mu     sync.Mutex
	rows   map[string]processor.Row
	states map[int32]processor.PartitionState
	calls  int
	gate   chan struct{} // when set, Persist waits for it (a stalled database)
	fail   error         // when set, Persist fails with it (a database that is down)
}

func (f *fakeStore) Persist(ctx context.Context, rows []processor.Row, states []processor.PartitionState) (int64, error) {
	f.mu.Lock()
	gate, fail := f.gate, f.fail
	f.mu.Unlock()
	if fail != nil {
		return 0, fail
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.rows == nil {
		f.rows, f.states = map[string]processor.Row{}, map[int32]processor.PartitionState{}
	}
	var n int64
	for _, r := range rows {
		k := r.Tick.EventID + "|" + r.Tick.EventTime.String()
		if _, ok := f.rows[k]; !ok {
			f.rows[k] = r
			n++
		}
	}
	for _, s := range states { // never backwards, like the GREATEST upsert
		old := f.states[s.Partition]
		s.LastOffset = max(s.LastOffset, old.LastOffset)
		if old.MaxEventTime.After(s.MaxEventTime) {
			s.MaxEventTime = old.MaxEventTime
		}
		f.states[s.Partition] = s
	}
	return n, nil
}

func (f *fakeStore) States(context.Context) (map[int32]processor.PartitionState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.states), nil
}

func (f *fakeStore) setState(s processor.PartitionState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.states == nil {
		f.rows, f.states = map[string]processor.Row{}, map[int32]processor.PartitionState{}
	}
	f.states[s.Partition] = s
}

type fakeSink struct {
	mu   sync.Mutex
	ws   []processor.DirtyWindow
	busy int // answer backpressure this many times first
}

func (f *fakeSink) MarkDirty(_ context.Context, ws []processor.DirtyWindow) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.busy > 0 {
		f.busy--
		return fmt.Errorf("sink full: %w", processor.ErrBackpressure)
	}
	f.ws = append(f.ws, ws...)
	return nil
}

type harness struct {
	cons  *fakeConsumer
	dlq   *fakeDLQ
	store *fakeStore
	sink  *fakeSink
	m     *processor.Metrics
	reg   *events.Registry
	clk   *clock.Fake
}

func newHarness(t *testing.T, batches ...[]*kgo.Record) *harness {
	t.Helper()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	m, err := processor.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return &harness{cons: &fakeConsumer{batches: batches}, dlq: &fakeDLQ{}, store: &fakeStore{}, sink: &fakeSink{}, m: m, reg: reg, clk: clock.NewFake(now)}
}

// run runs the pipeline until every batch is committed (or the test times out).
func (h *harness) run(t *testing.T, cfg processor.Config, wantCommitted int) {
	t.Helper()
	p := processor.New(cfg, processor.Deps{DLQ: h.dlq, Store: h.store, Sink: h.sink, Registry: h.reg, Clock: h.clk, Metrics: h.m})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, h.cons) }()
	tc.WaitFor(t, func() bool {
		return h.cons.count() >= wantCommitted
	}, 10*time.Second)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func baseConfig() processor.Config {
	return processor.Config{Group: "g", Topic: "market.ticks", InvalidTopic: "market.invalid", BatchSize: 500,
		BatchMaxWait: 50 * time.Millisecond, AllowedLateness: 30 * time.Second, MaxLateness: 10 * time.Minute}
}

func dlqPayload(t *testing.T, r *kgo.Record) (string, map[string]any) {
	t.Helper()
	env, err := events.Unmarshal[map[string]any](r.Value)
	if err != nil {
		t.Fatal(err)
	}
	reason, _ := kafka.Header(r, "reason")
	return reason, env.Payload
}

func TestPipeline_PoisonGoesToTheDLQAndValidTicksAreStored(t *testing.T) {
	t.Parallel()
	at := now.Add(-time.Minute)
	batch := []*kgo.Record{
		rec(0, 0, []byte(`{"event_id":`)),                                // poison at the head of the partition
		rec(0, 1, tickValue("e1", "ACME", "101.25", at, 1)),              // valid
		rec(0, 2, tickValue("e2", "ACME", "-1", at, 1)),                  // schema: price > 0
		rec(0, 3, tickValue("e3", "ACME", "101", at, 2)),                 // a version this processor does not know
		rec(0, 4, tickValue("e4", "ACME", "101", now.Add(time.Hour), 1)), // domain: future
		rec(1, 0, tickValue("e5", "BOLT", "48.10", at, 1)),               // valid, another partition
		rec(1, 1, []byte(`{"event_id":"x","event_type":"market.quote","event_version":1,"occurred_at":"2026-11-02T14:30:00Z","producer":"p","correlation_id":"c","aggregate_id":"a","payload":{}}`)),
	}
	h := newHarness(t, batch)
	h.run(t, baseConfig(), len(batch))

	if len(h.store.rows) != 2 {
		t.Fatalf("%d rows stored, want the 2 valid ticks", len(h.store.rows))
	}
	want := map[int64]string{0: "bad_json", 2: "schema_invalid", 3: "unknown_version", 4: "future_timestamp"}
	got := map[string]int{}
	for _, r := range h.dlq.recs {
		reason, p := dlqPayload(t, r)
		got[reason]++
		if p["source_topic"] != "market.ticks" || p["source_partition"] == nil || p["source_offset"] == nil {
			t.Errorf("DLQ record without its source: %v", p)
		}
		orig, _ := base64.StdEncoding.DecodeString(p["original"].(string))
		if int32(p["source_partition"].(float64)) == 0 {
			if w := want[int64(p["source_offset"].(float64))]; w != reason {
				t.Errorf("offset %v: reason %s, want %s", p["source_offset"], reason, w)
			}
		}
		if len(orig) == 0 {
			t.Error("DLQ record lost the original bytes")
		}
		if err := h.reg.Validate("envelope.v1", r.Value); err != nil {
			t.Errorf("DLQ record does not match market_invalid.v1: %v", err)
		}
	}
	if len(h.dlq.recs) != 5 || got["unknown_event_type"] != 1 {
		t.Errorf("DLQ reasons %v, want 5 records incl. unknown_event_type", got)
	}
	if v := testutil.ToFloat64(h.m.DLQ.WithLabelValues("bad_json")); v != 1 {
		t.Errorf("dlq{bad_json} = %v", v)
	}
	if s := h.store.states[0]; s.LastOffset != 4 || !s.MaxEventTime.Equal(at) {
		t.Errorf("partition 0 state %+v; want offset 4 and the valid tick's time", s)
	}
	if len(h.sink.ws) != 4 { // two ticks, each in a 1m and a 5m window
		t.Errorf("dirty windows %v, want 4", h.sink.ws)
	}
}

func TestPipeline_DuplicatesAreCounted(t *testing.T) {
	t.Parallel()
	at := now.Add(-time.Minute)
	b1 := []*kgo.Record{rec(0, 0, tickValue("e1", "ACME", "1", at, 1)), rec(0, 1, tickValue("e2", "ACME", "1", at, 1))}
	b2 := []*kgo.Record{rec(0, 2, tickValue("e1", "ACME", "1", at, 1)), rec(0, 3, tickValue("e2", "ACME", "1", at, 1)), rec(0, 4, tickValue("e3", "ACME", "1", at, 1))}
	h := newHarness(t, b1, b2)
	h.run(t, baseConfig(), 5)
	if v := testutil.ToFloat64(h.m.Duplicates); v != 2 || len(h.store.rows) != 3 {
		t.Errorf("duplicates %v, rows %d; want 2 and 3", v, len(h.store.rows))
	}
}

func TestPipeline_LateTicksAreFlaggedOrRejected(t *testing.T) {
	t.Parallel()
	latest := now.Add(-time.Minute)
	b := []*kgo.Record{
		rec(0, 0, tickValue("new", "ACME", "1", latest, 1)),
		rec(0, 1, tickValue("ooo", "ACME", "1", latest.Add(-5*time.Second), 1)),  // within allowed lateness: on time
		rec(0, 2, tickValue("late", "ACME", "1", latest.Add(-3*time.Minute), 1)), // window closed, within max lateness
		rec(0, 3, tickValue("old", "ACME", "1", latest.Add(-20*time.Minute), 1)), // beyond max lateness
		rec(1, 0, tickValue("p1", "ACME", "1", latest.Add(-20*time.Minute), 1)),  // another partition has its own watermark
	}
	h := newHarness(t, b)
	h.run(t, baseConfig(), len(b))
	late := map[string]bool{}
	for _, r := range h.store.rows {
		late[r.Tick.EventID] = r.Late
	}
	if len(late) != 4 || late["new"] || late["ooo"] || !late["late"] || late["p1"] {
		t.Errorf("stored late flags %v; want new/ooo/p1 on time, late flagged, old rejected", late)
	}
	if len(h.dlq.recs) != 1 {
		t.Fatalf("%d DLQ records, want the too-late tick", len(h.dlq.recs))
	}
	if reason, _ := dlqPayload(t, h.dlq.recs[0]); reason != "too_late" {
		t.Errorf("reason %s, want too_late", reason)
	}
	if v := testutil.ToFloat64(h.m.Late.WithLabelValues("recompute")); v != 1 {
		t.Errorf("late{recompute} = %v", v)
	}
	if v := testutil.ToFloat64(h.m.Late.WithLabelValues("dlq")); v != 1 {
		t.Errorf("late{dlq} = %v", v)
	}
}

// TestPipeline_DLQFailureRetriesTheBatchWithoutCommitting is task 05.04 §8's "DLQ publish failure":
// the batch is retried until the DLQ write succeeds, and nothing is committed before that.
func TestPipeline_DLQFailureRetriesTheBatchWithoutCommitting(t *testing.T) {
	t.Parallel()
	at := now.Add(-time.Minute)
	b := []*kgo.Record{rec(0, 0, []byte(`not json`)), rec(0, 1, tickValue("e1", "ACME", "1", at, 1))}
	h := newHarness(t, b)
	h.dlq.fails = 3
	p := processor.New(baseConfig(), processor.Deps{DLQ: h.dlq, Store: h.store, Sink: h.sink, Registry: h.reg, Clock: h.clk, Metrics: h.m})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, h.cons) }()
	for attempt := 1; attempt <= 3; attempt++ {
		tc.WaitFor(t, func() bool { return h.clk.Waiters() >= 1 }, 10*time.Second) // the backoff after a failed attempt
		committed := h.cons.count()
		if committed != 0 {
			t.Fatalf("after failed attempt %d: %d records committed", attempt, committed)
		}
		h.clk.Advance(time.Minute)
	}
	tc.WaitFor(t, func() bool {
		return h.cons.count() == 2
	}, 10*time.Second)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if h.dlq.calls != 4 || len(h.dlq.recs) != 1 || len(h.store.rows) != 1 {
		t.Errorf("dlq calls %d, DLQ records %d, rows %d; want 4, 1, 1", h.dlq.calls, len(h.dlq.recs), len(h.store.rows))
	}
	if v := testutil.ToFloat64(h.m.BatchFailures.WithLabelValues("dlq")); v != 3 {
		t.Errorf("batch_failures{dlq} = %v, want 3", v)
	}
	if v := testutil.ToFloat64(h.m.DLQ.WithLabelValues("bad_json")); v != 1 {
		t.Errorf("a retried batch counted its DLQ record %v times", v)
	}
}

func TestDecode_NormalizesTimesAndKeepsExactPrices(t *testing.T) {
	t.Parallel()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 2, 9, 29, 0, 0, time.FixedZone("EST", -5*3600))
	tk, reason, _ := processor.Decode(reg, tickValue("e1", "ACME", "101.123456789012", at, 1), now)
	if reason != domain.ReasonNone || tk.EventTime.Location() != time.UTC || !tk.EventTime.Equal(at) || tk.Price.String() != "101.123456789012" {
		t.Errorf("decoded %+v (%s)", tk, reason)
	}
	_, reason, detail := processor.Decode(reg, tickValue("e2", "ACME", "-1", at, 1), now)
	if reason != "schema_invalid" || !strings.Contains(detail, "/payload/price") {
		t.Errorf("negative price: %s %q", reason, detail)
	}
	var big strings.Builder
	big.WriteString(`{"pad":"`)
	big.WriteString(strings.Repeat("x", 2_000_000))
	big.WriteString(`"}`)
	if _, reason, _ := processor.Decode(reg, []byte(big.String()), now); reason != "too_large" {
		t.Errorf("a 2 MB value: %s, want too_large", reason)
	}
}

// TestDecode_ToleratesUnknownOptionalFields (FR-KAFKA-02, 10.01): a newer producer that adds
// optional fields, to the envelope or the payload, at the same event_version, is still read
// (docs/architecture/event-schemas.md): forward compatibility, not a DLQ.
func TestDecode_ToleratesUnknownOptionalFields(t *testing.T) {
	t.Parallel()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 2, 14, 29, 0, 0, time.UTC)
	v := string(tickValue("e1", "ACME", "101.5", at, 1))
	v = strings.Replace(v, `"producer":"p",`, `"producer":"p","schema_hint":"v1.1",`, 1)
	v = strings.Replace(v, `"sequence":1}`, `"sequence":1,"exchange":"XNAS","conditions":["regular"]}`, 1)
	tk, reason, detail := processor.Decode(reg, []byte(v), now)
	if reason != domain.ReasonNone || tk.EventID != "e1" || tk.Price.String() != "101.5" {
		t.Fatalf("a tick with unknown optional fields: %+v, %s %q; want it accepted", tk, reason, detail)
	}
}

// TestDecode_RejectsWhatTheDatabaseCannotStore (05.04 review): a NUL in a text field, or a price
// beyond numeric's range, would fail every INSERT and stall the partition; they go to the DLQ.
func TestDecode_RejectsWhatTheDatabaseCannotStore(t *testing.T) {
	t.Parallel()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	at := now.Add(-time.Minute)
	for name, v := range map[string][]byte{
		"nul in event id": bytes.ReplaceAll(tickValue("aNULb", "ACME", "1", at, 1), []byte("NUL"), []byte(`\u0000`)),
		"tiny price":      tickValue("e1", "ACME", "1e-20000", at, 1),
		"huge price":      tickValue("e2", "ACME", "1e200000", at, 1),
		"no version": []byte(`{"event_id":"x","event_type":"market.tick","occurred_at":"2026-11-02T14:30:00Z","producer":"p",` +
			`"correlation_id":"c","aggregate_id":"a","payload":{}}`),
	} {
		if _, reason, _ := processor.Decode(reg, v, now); reason != processor.ReasonSchemaInvalid {
			t.Errorf("%s: reason %q, want schema_invalid", name, reason)
		}
	}
}

// TestPipeline_DLQRecordsFitTheBrokerLimit (05.04 review): a large reject must still fit one
// Kafka record (1 MiB), or the DLQ publish fails forever.
func TestPipeline_DLQRecordsFitTheBrokerLimit(t *testing.T) {
	t.Parallel()
	b := []*kgo.Record{
		rec(0, 0, []byte(strings.Repeat("x", 900_000))),                   // bad_json
		rec(0, 1, []byte(`{"p":"`+strings.Repeat("y", 1_100_000)+`"}`)),   // too_large
		rec(0, 2, tickValue("e", strings.Repeat("é", 3000), "1", now, 1)), // unknown type? no: schema_invalid with a long detail
	}
	h := newHarness(t, b)
	h.run(t, baseConfig(), len(b))
	if len(h.dlq.recs) != 3 {
		t.Fatalf("%d DLQ records, want 3", len(h.dlq.recs))
	}
	for _, r := range h.dlq.recs {
		if len(r.Value) > 900_000 {
			t.Errorf("DLQ record of %d bytes; must stay well under 1 MiB", len(r.Value))
		}
		if !utf8.Valid(r.Value) || strings.Contains(string(r.Value), `�`) {
			t.Error("DLQ record has a broken UTF-8 detail")
		}
		if err := h.reg.Validate("envelope.v1", r.Value); err != nil {
			t.Error(err)
		}
	}
}

// TestPipeline_RedeliveredBatchIsNotRejectedAsTooLate (05.04 review): a batch stored before a crash
// but not committed is redelivered against a watermark it advanced itself; its old ticks must not
// turn into too_late rejects, while new offsets still follow the policy.
func TestPipeline_RedeliveredBatchIsNotRejectedAsTooLate(t *testing.T) {
	t.Parallel()
	latest := now.Add(-time.Minute)
	h := newHarness(t, []*kgo.Record{
		rec(0, 5, tickValue("old-stored", "ACME", "1", latest.Add(-20*time.Minute), 1)),
		rec(0, 11, tickValue("old-new", "ACME", "1", latest.Add(-20*time.Minute), 1)),
	})
	h.store.setState(processor.PartitionState{Partition: 0, LastOffset: 10, MaxEventTime: latest})
	h.run(t, baseConfig(), 2)
	if len(h.dlq.recs) != 1 {
		t.Fatalf("%d DLQ records, want only offset 11", len(h.dlq.recs))
	}
	if _, p := dlqPayload(t, h.dlq.recs[0]); p["source_offset"].(float64) != 11 {
		t.Errorf("DLQ'd offset %v, want 11", p["source_offset"])
	}
	if len(h.sink.ws) != 2 { // the redelivered tick's 1m and 5m windows
		t.Errorf("dirty windows %v, want the redelivered tick's two", h.sink.ws)
	}
}

// TestPipeline_WatermarksComeFromTheStoreEachBatch (05.04 review): a partition another group
// member advanced is judged by the stored watermark, not a stale in-memory one.
func TestPipeline_WatermarksComeFromTheStoreEachBatch(t *testing.T) {
	t.Parallel()
	latest := now.Add(-time.Minute)
	h := newHarness(t,
		[]*kgo.Record{rec(3, 0, tickValue("a", "ACME", "1", latest.Add(-time.Hour), 1))},
		[]*kgo.Record{rec(3, 101, tickValue("b", "ACME", "1", latest.Add(-20*time.Minute), 1))},
	)
	h.cons.before = func(i int) {
		if i == 1 { // between the batches, another member stored partition 3 up to offset 100
			h.store.setState(processor.PartitionState{Partition: 3, LastOffset: 100, MaxEventTime: latest})
		}
	}
	h.run(t, baseConfig(), 2)
	if len(h.dlq.recs) != 1 {
		t.Fatalf("%d DLQ records, want b as too_late", len(h.dlq.recs))
	}
	if reason, _ := dlqPayload(t, h.dlq.recs[0]); reason != "too_late" {
		t.Errorf("reason %s, want too_late", reason)
	}
}

// TestPipeline_KeepRawStoresOnlyWhatJSONBAccepts (05.04 review): with FF_STREAM_KEEP_RAW on, a
// value jsonb would reject (a NUL escape anywhere, a lone surrogate) must not stall the batch.
func TestPipeline_KeepRawStoresOnlyWhatJSONBAccepts(t *testing.T) {
	t.Parallel()
	at := now.Add(-time.Minute)
	withExtra := func(id, extra string) []byte {
		v := tickValue(id, "ACME", "101.000000000000000001", at, 1)
		return append(v[:len(v)-1], []byte(`,"x":"`+extra+`"}`)...)
	}
	h := newHarness(t, []*kgo.Record{
		rec(0, 0, withExtra("nul", `a\u0000b`)),
		rec(0, 1, withExtra("surrogate", `\ud800`)),
	})
	cfg := baseConfig()
	cfg.KeepRaw = true
	h.run(t, cfg, 2)
	raw := map[string][]byte{}
	for _, r := range h.store.rows {
		raw[r.Tick.EventID] = r.Raw
	}
	if len(raw) != 2 || raw["nul"] != nil {
		t.Errorf("raw %q; want both stored, the NUL one without raw", raw)
	}
	if s := string(raw["surrogate"]); strings.Contains(s, `\ud800`) || !strings.Contains(s, "101.000000000000000001") {
		t.Errorf("surrogate raw %s; want it re-encoded with the exact price", s)
	}
}

// TestPipeline_BackpressureWaitsWithoutCountingFailures (05.05 review): a sink that is full
// (processor.ErrBackpressure, e.g. aggregator.ErrBacklogFull) holds the batch uncommitted until it
// accepts, without counting batch failures.
func TestPipeline_BackpressureWaitsWithoutCountingFailures(t *testing.T) {
	t.Parallel()
	h := newHarness(t, []*kgo.Record{rec(0, 0, tickValue("e1", "ACME", "1", now.Add(-time.Minute), 1))})
	h.sink.busy = 2
	p := processor.New(baseConfig(), processor.Deps{DLQ: h.dlq, Store: h.store, Sink: h.sink, Registry: h.reg, Clock: h.clk, Metrics: h.m})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, h.cons) }()
	for range 2 {
		tc.WaitFor(t, func() bool { return h.clk.Waiters() >= 1 }, 10*time.Second)
		committed := h.cons.count()
		if committed != 0 {
			t.Fatal("committed while the sink pushed back")
		}
		h.clk.Advance(time.Minute)
	}
	tc.WaitFor(t, func() bool { return h.cons.count() == 1 }, 10*time.Second)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if v := testutil.ToFloat64(h.m.BatchFailures.WithLabelValues("sink")); v != 0 {
		t.Errorf("batch_failures{sink} = %v; backpressure is not a failure", v)
	}
}

// TestShouldPause_Hysteresis: pause when the fullest queue reaches 3/4 of its depth or the backlog
// its cap, resume only at 1/4 and below 90 % of the cap, hold the state in between.
func TestShouldPause_Hysteresis(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name                                string
		paused                              bool
		fullest, depth, backlog, backlogMax int
		want                                bool
	}{
		{"idle", false, 0, 4, -1, 0, false},
		{"fullest queue at 3/4", false, 3, 4, -1, 0, true},
		{"between: keeps running", false, 2, 4, -1, 0, false},
		{"between: stays paused", true, 2, 4, -1, 0, true},
		{"every queue at 1/4: resumes", true, 1, 4, -1, 0, false},
		{"backlog full", false, 0, 4, 100, 100, true},
		{"backlog at 95 %: stays paused", true, 0, 4, 95, 100, true},
		{"backlog below 90 %: resumes", true, 0, 4, 89, 100, false},
		{"backlog ignored without a cap", false, 0, 4, 1_000_000, 0, false},
	} {
		if got := processor.ShouldPauseForTest(c.paused, c.fullest, c.depth, c.backlog, c.backlogMax); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// manyBatches returns n one-record batches of distinct ticks, all on partition 0.
func manyBatches(n int) [][]*kgo.Record {
	out := make([][]*kgo.Record, n)
	for i := range out {
		out[i] = []*kgo.Record{rec(0, int64(i), tickValue(fmt.Sprintf("b%03d", i), "ACME", "1", now.Add(-time.Minute), 1))}
	}
	return out
}

// startRun runs a pipeline until the test stops it with the returned func, which returns Run's error.
func (h *harness) startRun(t *testing.T, cfg processor.Config) (*processor.Pipeline, func() error) {
	t.Helper()
	p := processor.New(cfg, processor.Deps{DLQ: h.dlq, Store: h.store, Sink: h.sink, Registry: h.reg, Clock: h.clk, Metrics: h.m})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx, h.cons) }()
	return p, func() error { cancel(); return <-done }
}

// TestPipeline_StalledDatabasePausesTheFetchThenResumes is task 05.06's slow-DB behaviour at unit
// level: with the store stalled the queues fill, the fetch pauses (backpressure_active = 1) and
// nothing is committed; once the store recovers everything is stored and committed, and the fetch
// resumes. The queues never hold more than their capacity.
func TestPipeline_StalledDatabasePausesTheFetchThenResumes(t *testing.T) {
	t.Parallel()
	h := newHarness(t, manyBatches(40)...)
	h.store.gate = make(chan struct{})
	cfg := baseConfig()
	cfg.QueueDepth, cfg.DecodeWorkers, cfg.PersistWorkers = 2, 1, 1
	_, stop := h.startRun(t, cfg)
	tc.WaitFor(t, func() bool { return testutil.ToFloat64(h.m.Backpressure) == 1 }, 10*time.Second)
	if q := testutil.ToFloat64(h.m.Queued); q > 4 {
		t.Errorf("%v batches queued; capacity is 4", q)
	}
	if n := h.cons.count(); n != 0 {
		t.Errorf("%d records committed while the database is stalled", n)
	}
	close(h.store.gate)
	tc.WaitFor(t, func() bool { return h.cons.count() == 40 }, 10*time.Second)
	// The fetch rechecks the pressure before each poll: once drained, it resumes.
	tc.WaitFor(t, func() bool { return testutil.ToFloat64(h.m.Backpressure) == 0 }, 10*time.Second)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	h.cons.mu.Lock()
	pauses, resumes := h.cons.pauses, h.cons.resumes
	h.cons.mu.Unlock()
	if pauses == 0 || resumes == 0 || testutil.ToFloat64(h.m.Backpressure) != 0 {
		t.Errorf("pauses %d, resumes %d, gauge %v; want both and a released gauge", pauses, resumes, testutil.ToFloat64(h.m.Backpressure))
	}
	if len(h.store.rows) != 40 {
		t.Errorf("%d rows, want 40", len(h.store.rows))
	}
}

// TestPipeline_ShutdownDrainsAndCommits is task 05.06's graceful shutdown at unit level: batches
// queued when the stop comes are still made durable and committed, and Run returns nil.
func TestPipeline_ShutdownDrainsAndCommits(t *testing.T) {
	t.Parallel()
	h := newHarness(t, manyBatches(10)...)
	h.store.gate = make(chan struct{})
	_, stop := h.startRun(t, baseConfig())
	// Stop once the fetch has handed all 10 on (it polls again only then), not once the 10th is
	// polled: the pipeline holds exactly 10 here, and a stop while the 10th still waits for room
	// abandons it, correctly (it is read again), which failed this test on loaded CI (10.01).
	tc.WaitFor(t, func() bool { h.cons.mu.Lock(); defer h.cons.mu.Unlock(); return h.cons.idle }, 10*time.Second)
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	close(h.store.gate) // the database answers again while the shutdown drains
	if err := <-stopped; err != nil {
		t.Fatalf("Run after a clean drain: %v", err)
	}
	if n := h.cons.count(); n != 10 || len(h.store.rows) != 10 {
		t.Errorf("committed %d, stored %d; want every polled record stored and committed", n, len(h.store.rows))
	}
}

// TestPipeline_ShutdownTimeoutCommitsOnlyWhatIsDurable: a drain cut short by FF_SHUTDOWN_TIMEOUT
// returns ErrDrainTimeout and commits nothing that is not durable.
func TestPipeline_ShutdownTimeoutCommitsOnlyWhatIsDurable(t *testing.T) {
	t.Parallel()
	h := newHarness(t, manyBatches(3)...)
	h.store.gate = make(chan struct{}) // never opened: the database is stuck
	cfg := baseConfig()
	cfg.ShutdownTimeout = 30 * time.Second
	_, stop := h.startRun(t, cfg)
	tc.WaitFor(t, func() bool { h.cons.mu.Lock(); defer h.cons.mu.Unlock(); return h.cons.polled == 3 }, 10*time.Second)
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	tc.WaitFor(t, func() bool { return h.clk.Waiters() >= 1 }, 10*time.Second) // the drain's timer
	h.clk.Advance(30 * time.Second)
	if err := <-stopped; !errors.Is(err, processor.ErrDrainTimeout) {
		t.Fatalf("Run = %v, want ErrDrainTimeout", err)
	}
	if n := h.cons.count(); n != 0 {
		t.Errorf("%d records committed without being stored", n)
	}
}

// TestPipeline_RevokeDrainsCommitsAndRefuses: Revoked waits for the partition's in-flight batch,
// commits it, and afterwards the partition's records are no longer taken.
func TestPipeline_RevokeDrainsCommitsAndRefuses(t *testing.T) {
	t.Parallel()
	h := newHarness(t, []*kgo.Record{rec(0, 0, tickValue("a", "ACME", "1", now.Add(-time.Minute), 1))})
	h.store.gate = make(chan struct{})
	p, stop := h.startRun(t, baseConfig())
	tc.WaitFor(t, func() bool { h.cons.mu.Lock(); defer h.cons.mu.Unlock(); return h.cons.polled == 1 }, 10*time.Second)
	revoked := make(chan struct{})
	go func() { p.Revoked(t.Context(), []int32{0}); close(revoked) }()
	select {
	case <-revoked:
		t.Fatal("Revoked returned with the partition's batch still in flight")
	case <-time.After(50 * time.Millisecond): //nolint:forbidigo // a bounded check that Revoked is still waiting
	}
	close(h.store.gate)
	<-revoked
	if n := h.cons.count(); n != 1 {
		t.Errorf("committed %d after the revoke, want the drained record", n)
	}
	h.cons.mu.Lock()
	h.cons.batches = append(h.cons.batches, []*kgo.Record{rec(0, 1, tickValue("b", "ACME", "1", now.Add(-time.Minute), 1))})
	h.cons.mu.Unlock()
	tc.WaitFor(t, func() bool { h.cons.mu.Lock(); defer h.cons.mu.Unlock(); return h.cons.polled == 2 }, 10*time.Second)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if len(h.store.rows) != 1 || h.cons.count() != 1 {
		t.Errorf("rows %d, committed %d after a record of the revoked partition; want it refused", len(h.store.rows), h.cons.count())
	}
}

// TestPipeline_SustainedDatabaseFailureFlipsReadiness: /readyz turns unready once writes have
// failed for 10 s, and ready again once one succeeds.
func TestPipeline_SustainedDatabaseFailureFlipsReadiness(t *testing.T) {
	t.Parallel()
	h := newHarness(t, manyBatches(1)...)
	h.store.fail = errors.New("connection refused")
	p, stop := h.startRun(t, baseConfig())
	for i := 0; testutil.ToFloat64(h.m.BatchFailures.WithLabelValues("db")) < 1; i++ {
		tc.WaitFor(t, func() bool {
			return h.clk.Waiters() >= 1 || testutil.ToFloat64(h.m.BatchFailures.WithLabelValues("db")) >= 1
		}, 10*time.Second)
	}
	if err := p.Ready(t.Context()); err != nil {
		t.Errorf("unready after one failure: %v", err)
	}
	for p.Ready(t.Context()) == nil { // retries back off on the fake clock
		tc.WaitFor(t, func() bool { return h.clk.Waiters() >= 1 }, 10*time.Second)
		h.clk.Advance(5 * time.Second)
	}
	h.store.mu.Lock()
	h.store.fail = nil
	h.store.mu.Unlock()
	// Wake the backoff whenever it sleeps: a single Advance can land before the worker registers
	// its sleep, and the fake clock would then never wake it.
	tc.WaitFor(t, func() bool {
		if p.Ready(t.Context()) == nil {
			return true
		}
		if h.clk.Waiters() >= 1 {
			h.clk.Advance(10 * time.Second)
		}
		return false
	}, 10*time.Second)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

// TestPipeline_SlowRevokeStillCommitsWhatIsDurable (05.06 review): when a revoked partition's
// last batch does not drain in time, the batches before it, already durable, are still committed.
func TestPipeline_SlowRevokeStillCommitsWhatIsDurable(t *testing.T) {
	t.Parallel()
	h := newHarness(t, manyBatches(1)...)
	cfg := baseConfig()
	cfg.ShutdownTimeout = 200 * time.Millisecond
	cfg.CommitInterval = time.Hour // only the revoke commits
	p, stop := h.startRun(t, cfg)
	tc.WaitFor(t, func() bool { h.store.mu.Lock(); defer h.store.mu.Unlock(); return len(h.store.rows) == 1 }, 10*time.Second)
	h.store.mu.Lock()
	h.store.gate = make(chan struct{}) // the next batch gets stuck
	h.store.mu.Unlock()
	h.cons.mu.Lock()
	h.cons.batches = append(h.cons.batches, []*kgo.Record{rec(0, 1, tickValue("stuck", "ACME", "1", now.Add(-time.Minute), 1))})
	h.cons.mu.Unlock()
	tc.WaitFor(t, func() bool { h.cons.mu.Lock(); defer h.cons.mu.Unlock(); return h.cons.polled == 2 }, 10*time.Second)
	p.Revoked(t.Context(), []int32{0}) // waits 200 ms for the stuck batch, in real time
	if n := h.cons.count(); n != 1 {
		t.Errorf("committed %d after a slow revoke; want the durable first record", n)
	}
	h.store.mu.Lock()
	close(h.store.gate)
	h.store.mu.Unlock()
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}
