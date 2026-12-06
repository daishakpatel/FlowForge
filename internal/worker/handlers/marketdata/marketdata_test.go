package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/digest"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
	"github.com/daishakpatel/flowforge/internal/stream/replay"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
	"github.com/daishakpatel/flowforge/pkg/events"
)

func TestMain(m *testing.M) { tc.LeakCheck(m) }

var (
	now    = time.Date(2026, 12, 6, 12, 3, 20, 0, time.UTC)
	update = flag.Bool("update", false, "rewrite testdata/golden/market-data-hourly.sha256")
)

func task(input string, attempt int) handlers.TaskContext {
	return handlers.TaskContext{TaskID: "tsk_1", AttemptNumber: attempt, RunID: "run_1", Input: json.RawMessage(input),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func dec(s string) decimal.Decimal { return decimal.RequireFromString(s) }

func code(t *testing.T, err error) (string, bool) {
	t.Helper()
	if err == nil {
		t.Fatal("no error")
	}
	return handlers.Classify(err)
}

// fakePublisher records the event ids it sent; it fails once failAfter records went out.
type fakePublisher struct {
	mu        sync.Mutex
	ids       []string
	failAfter int // 0: never
}

func (p *fakePublisher) Produce(_ context.Context, recs ...*kgo.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range recs {
		if p.failAfter > 0 && len(p.ids) >= p.failAfter {
			return errors.New("broker unreachable")
		}
		for _, h := range r.Headers {
			if h.Key == producer.HeaderEventID {
				p.ids = append(p.ids, string(h.Value))
			}
		}
	}
	return nil
}

// memBatches is BatchStore in memory.
type memBatches struct {
	mu   sync.Mutex
	rows map[string]*Batch
}

func (m *memBatches) Claim(_ context.Context, id string, spec []byte) (StoredBatch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rows == nil {
		m.rows = map[string]*Batch{}
	}
	b, ok := m.rows[id]
	if !ok {
		b = &Batch{}
		if err := json.Unmarshal(spec, &b.Spec); err != nil {
			return StoredBatch{}, err
		}
		m.rows[id] = b
	}
	s, _ := json.Marshal(b.Spec)
	var summary []byte
	if b.Published > 0 {
		summary, _ = json.Marshal(producer.Summary{Read: b.Published, Published: b.Published})
	}
	return StoredBatch{Spec: s, Published: b.Published > 0, Summary: summary}, nil
}

func (m *memBatches) MarkPublished(_ context.Context, id string, summary []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var s producer.Summary
	if err := json.Unmarshal(summary, &s); err != nil {
		return err
	}
	m.rows[id].Published = s.Published
	return nil
}

func newGenerate(t *testing.T, pub *fakePublisher) (*GenerateTicks, *memBatches) {
	t.Helper()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	m, err := producer.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	store := &memBatches{}
	return &GenerateTicks{Batches: store, Publisher: pub, Registry: reg, Metrics: m, Clock: clock.NewFake(now)}, store
}

func decodeAs[T any](t *testing.T, raw json.RawMessage) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return v
}

// TestGenerateTicks_SameBatchPublishesOnce (05.10 §8): a second execution of a published batch
// (a retry, a duplicate delivery) publishes nothing and returns the same batch.
func TestGenerateTicks_SameBatchPublishesOnce(t *testing.T) {
	t.Parallel()
	pub := &fakePublisher{}
	g, _ := newGenerate(t, pub)
	in := `{"batch_id":"b1","seed":7,"symbols":["ACME","BETA"],"rate":10,"count":200}`
	r1, err := g.Execute(t.Context(), task(in, 1))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := g.Execute(t.Context(), task(in, 2))
	if err != nil {
		t.Fatal(err)
	}
	b1, b2 := decodeAs[Batch](t, r1), decodeAs[Batch](t, r2)
	if len(pub.ids) != 200 || b1.Published != 200 || b1.AlreadyPublished || !b2.AlreadyPublished {
		t.Fatalf("%d records sent; first %+v, second %+v; want 200 sent once, the second marked already published", len(pub.ids), b1, b2)
	}
	if !b1.From.Equal(b2.From) || b1.ExpectedDigest == "" || b1.ExpectedDigest != b2.ExpectedDigest {
		t.Errorf("the two executions disagree: %+v vs %+v", b1, b2)
	}
	if !b1.From.Equal(b1.From.Truncate(5*time.Minute)) || !b1.To.Before(now) {
		t.Errorf("batch [%s, %s) at %s; want a 5-minute-aligned start and an end in the past", b1.From, b1.To, now)
	}
}

// TestGenerateTicks_RetryAfterAFailureSendsTheSameTicks: an attempt that failed halfway leaves
// the batch unpublished; the retry regenerates the same ticks (same event ids, same start, even
// with the clock moved on) and marks it published.
func TestGenerateTicks_RetryAfterAFailureSendsTheSameTicks(t *testing.T) {
	t.Parallel()
	pub := &fakePublisher{failAfter: 50}
	g, _ := newGenerate(t, pub)
	in := `{"batch_id":"b1","seed":7,"symbols":["ACME"],"rate":10,"count":120}`
	if _, err := g.Execute(t.Context(), task(in, 1)); err == nil {
		t.Fatal("the attempt with the broker down succeeded")
	} else if c, retry := code(t, err); !retry {
		t.Fatalf("a publish failure is %s, not retryable", c)
	}
	first := append([]string(nil), pub.ids...)
	pub.mu.Lock()
	pub.failAfter, pub.ids = 0, nil
	pub.mu.Unlock()
	g.Clock.(*clock.Fake).Advance(time.Hour)
	r, err := g.Execute(t.Context(), task(in, 2))
	if err != nil {
		t.Fatal(err)
	}
	if b := decodeAs[Batch](t, r); b.Published != 120 || len(pub.ids) != 120 || strings.Join(pub.ids[:50], ",") != strings.Join(first, ",") {
		t.Errorf("retry: %+v, %d ids; want all 120 sent, starting with the first attempt's 50", b, len(pub.ids))
	}
}

func TestGenerateTicks_RejectsBadInputAndConflictingBatches(t *testing.T) {
	t.Parallel()
	g, _ := newGenerate(t, &fakePublisher{})
	for _, in := range []string{
		`{"seed":1,"symbols":[],"rate":10,"count":10}`, `{"seed":1,"symbols":["acme"],"rate":10,"count":10}`,
		`{"seed":1,"symbols":["ACME"],"rate":0,"count":10}`, `{"seed":1,"symbols":["ACME"],"rate":10,"count":0}`,
		`{"seed":1,"symbols":["ACME"],"rate":10,"count":1000000}`, `{"seed":1,"symbols":["ACME"],"rate":10,"count":10,"inject":"bogus=1%"}`,
		`{"batch_id":"no spaces","seed":1,"symbols":["ACME"],"rate":10,"count":10}`, `not json`,
		`{"seed":1,"symbols":["ACME"],"rate":10,"count":10,"start":"2026-12-06T10:02:30Z"}`,                                                                  // not on a 5-minute boundary
		`{"seed":1,"symbols":["ACME"],"rate":10,"count":10,"start":"2026-12-06T12:05:00Z"}`,                                                                  // ends in the future
		`{"seed":1,"symbols":["ACME"],"rate":10,"count":10,"start":"2026-11-01T00:00:00Z"}`,                                                                  // older than 14 days
		`{"seed":1,"symbols":["A","B","C","D","E","F","G","H","I","J","K","L","M","N","O","P","Q","R","S","T","U","V","W","X","Y"],"rate":1,"count":200000}`, // more windows than a digest reads
	} {
		if _, err := g.Execute(t.Context(), task(in, 1)); err == nil {
			t.Errorf("%s accepted", in)
		} else if c, retry := code(t, err); retry || c != handlers.CodeInvalidInput {
			t.Errorf("%s: %s (retryable %v); want INVALID_INPUT", in, c, retry)
		}
	}
	if _, err := g.Execute(t.Context(), task(`{"batch_id":"b","seed":1,"symbols":["ACME"],"rate":10,"count":10}`, 1)); err != nil {
		t.Fatal(err)
	}
	_, err := g.Execute(t.Context(), task(`{"batch_id":"b","seed":2,"symbols":["ACME"],"rate":10,"count":10}`, 1))
	if c, retry := code(t, err); retry || c != CodeBatchConflict {
		t.Errorf("a reused batch id with another seed: %s (retryable %v); want %s", c, retry, CodeBatchConflict)
	}
}

// TestCanonicalSpec_StaysWithinTheMaxLateness: whenever it is generated, the canonical batch ends
// in the past and its first 1m window ends within the processor's max lateness (10 min) of a
// watermark near now, so live traffic on market.ticks cannot make its first windows too late.
func TestCanonicalSpec_StaysWithinTheMaxLateness(t *testing.T) {
	t.Parallel()
	for i := range 600 {
		at := now.Add(time.Duration(i) * time.Second)
		s := CanonicalSpec(at)
		watermark := at.Add(-domain.DefaultAllowedLateness)
		if first := s.Start.Add(time.Minute); watermark.Sub(first) > 10*time.Minute || !s.end().Before(at) {
			t.Fatalf("at %s: batch [%s, %s); its first window ends %s before the watermark (max 10m)", at, s.Start, s.end(), watermark.Sub(first))
		}
	}
}

// TestGenerateTicks_DefaultsTheBatchToTheRun: without batch_id, the run id keys the batch.
func TestGenerateTicks_DefaultsTheBatchToTheRun(t *testing.T) {
	t.Parallel()
	g, store := newGenerate(t, &fakePublisher{})
	if _, err := g.Execute(t.Context(), task(`{"seed":1,"symbols":["ACME"],"rate":10,"count":10}`, 1)); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.rows["run_1"]; !ok {
		t.Errorf("batches %v; want one keyed by the run id", store.rows)
	}
}

// TestCanonicalBatch_MatchesTheGoldenDigest pins the windows of workflows/market-data-hourly.yaml's
// batch (testdata/golden; regenerate with -update and review the diff).
func TestCanonicalBatch_MatchesTheGoldenDigest(t *testing.T) {
	t.Parallel()
	got, err := ExpectedDigest(t.Context(), CanonicalSpec(now))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("..", "..", "..", "..", "testdata", "golden", "market-data-hourly.sha256")
	if *update {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path) //nolint:gosec // G304: a fixed testdata path
	if err != nil {
		t.Fatal(err)
	}
	if got != strings.TrimSpace(string(want)) {
		t.Errorf("canonical batch digest %s; golden %s", got, want)
	}
	later, _ := ExpectedDigest(t.Context(), CanonicalSpec(now.Add(72*time.Hour)))
	if later != got {
		t.Error("the digest depends on when the batch is generated")
	}
}

// fakeProgress returns progress in order (the last one forever), advancing clk 1 s per read.
type fakeProgress struct {
	clk   *clock.Fake
	steps []Progress
	errs  []error
	n     int
}

func (f *fakeProgress) read(context.Context) (Progress, error) {
	f.clk.Advance(time.Second)
	i := min(f.n, len(f.steps)-1)
	f.n++
	var err error
	if i < len(f.errs) {
		err = f.errs[i]
	}
	return f.steps[i], err
}

func TestWaitForCatchup_WaitsForLagAndTheAggregator(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(now)
	p := &fakeProgress{clk: clk, steps: []Progress{{Lag: 50, DirtyWindows: 3}, {Lag: 0, DirtyWindows: 3}, {}, {}},
		errs: []error{nil, errors.New("kafka blip")}}
	w := &WaitForCatchup{Progress: p.read, Clock: clk}
	r, err := w.Execute(t.Context(), task(`{"max_lag":0,"timeout_seconds":30}`, 1))
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeAs[CatchupResult](t, r); got.Lag != 0 || got.DirtyWindows != 0 || got.Polls != 3 {
		t.Errorf("result %+v; want caught up on the third read", got)
	}
}

func TestWaitForCatchup_TimesOutRetryably(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(now)
	w := &WaitForCatchup{Progress: (&fakeProgress{clk: clk, steps: []Progress{{Lag: 10}}}).read, Clock: clk}
	_, err := w.Execute(t.Context(), task(`{"max_lag":0,"timeout_seconds":5}`, 1))
	if c, retry := code(t, err); !retry || c != CodeNotCaughtUp || !strings.Contains(err.Error(), "lag 10") {
		t.Errorf("stalled: %v (%s, retryable %v); want a retryable %s naming the lag", err, c, retry, CodeNotCaughtUp)
	}
}

// TestWaitForCatchup_UnreadablePipelineSaysSo: when no read succeeds, the failure does not report
// a lag of 0 (which would read as caught up).
func TestWaitForCatchup_UnreadablePipelineSaysSo(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(now)
	down := errors.New("kafka unreachable")
	w := &WaitForCatchup{Progress: (&fakeProgress{clk: clk, steps: []Progress{{}}, errs: []error{down, down, down, down, down, down}}).read, Clock: clk}
	_, err := w.Execute(t.Context(), task(`{"timeout_seconds":5}`, 1))
	if c, retry := code(t, err); !retry || c != CodeNotCaughtUp || !strings.Contains(err.Error(), "no successful read") || strings.Contains(err.Error(), "lag 0") {
		t.Errorf("unreadable: %v (%s); want a retryable %s saying no read succeeded", err, c, CodeNotCaughtUp)
	}
}

func TestEnsureProcessor_WaitsUntilHealthy(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(now)
	calls := 0
	e := &EnsureProcessor{Clock: clk, Probe: func(context.Context) error {
		clk.Advance(time.Second)
		if calls++; calls < 3 {
			return errors.New("503")
		}
		return nil
	}}
	if _, err := e.Execute(t.Context(), task(`{"wait_seconds":10}`, 1)); err != nil || calls != 3 {
		t.Fatalf("Execute: %v after %d probes; want healthy on the third", err, calls)
	}
	e.Probe = func(context.Context) error { clk.Advance(time.Second); return errors.New("connection refused") }
	_, err := e.Execute(t.Context(), task(`{"wait_seconds":3}`, 1))
	if c, retry := code(t, err); !retry || c != CodeProcessorUnhealthy {
		t.Errorf("never healthy: %s (retryable %v); want a retryable %s", c, retry, CodeProcessorUnhealthy)
	}
}

func TestQualityCheck_PassesOrFailsNonRetryably(t *testing.T) {
	t.Parallel()
	from := now.Add(-time.Hour).Truncate(time.Minute)
	full := func(_ context.Context, s quality.Spec) (quality.Inputs, error) {
		in := quality.Inputs{Windows: map[string][]quality.Window{}, Latest: map[string]time.Time{}}
		for at := s.From; at.Before(s.To); at = at.Add(time.Minute) {
			in.Windows["ACME"] = append(in.Windows["ACME"], quality.Window{Start: at, Count: 5})
		}
		in.Latest["ACME"] = s.To.Add(-time.Second)
		return in, nil
	}
	q := &QualityCheck{Load: full}
	in := `{"symbols":["ACME"],"window":"1m","from":"` + from.Format(time.RFC3339) + `","to":"` + from.Add(10*time.Minute).Format(time.RFC3339) + `"}`
	r, err := q.Execute(t.Context(), task(in, 1))
	if err != nil {
		t.Fatal(err)
	}
	if rep := decodeAs[quality.Report](t, r); !rep.Passed || rep.Expected != 10 || rep.Present != 10 {
		t.Errorf("report %+v; want 10 of 10, passed", rep)
	}
	q.Load = func(context.Context, quality.Spec) (quality.Inputs, error) { return quality.Inputs{}, nil }
	_, err = q.Execute(t.Context(), task(in, 1))
	if c, retry := code(t, err); retry || c != CodeQualityFailed || !strings.Contains(err.Error(), "completeness") {
		t.Errorf("no data: %v (%s, retryable %v); want a non-retryable %s naming completeness", err, c, retry, CodeQualityFailed)
	}
	q.Load = func(context.Context, quality.Spec) (quality.Inputs, error) {
		return quality.Inputs{}, errors.New("db down")
	}
	if _, retry := code(t, func() error { _, err := q.Execute(t.Context(), task(in, 1)); return err }()); !retry {
		t.Error("a database error must be retryable")
	}
}

// fakeReplays answers Run with status; it records the submitted ids.
type fakeReplays struct {
	status replay.Status
	err    error
	ids    []string
}

func (f *fakeReplays) Submit(_ context.Context, s replay.Spec) (replay.Job, error) {
	f.ids = append(f.ids, s.ID)
	return replay.Job{ID: s.ID, Spec: s, Status: replay.StatusPending}, s.Validate()
}

func (f *fakeReplays) Run(_ context.Context, id string) (replay.Job, error) {
	return replay.Job{ID: id, Status: f.status, EventsRead: 9, Error: "boom"}, f.err
}

func TestReplayRange_OneReplayPerAttempt(t *testing.T) {
	t.Parallel()
	in := `{"mode":"time_range","from_time":"2026-12-06T10:00:00Z","to_time":"2026-12-06T11:00:00Z","symbols":["ACME"]}`
	f := &fakeReplays{status: replay.StatusSucceeded}
	r := &ReplayRange{Replays: f}
	out, err := r.Execute(t.Context(), task(in, 2))
	if err != nil || decodeAs[replay.Job](t, out).EventsRead != 9 || f.ids[0] != "rpl-tsk_1-2" {
		t.Fatalf("succeeded: %s, %v, ids %v; want the job, id rpl-tsk_1-2", out, err, f.ids)
	}
	for _, c := range []struct {
		status replay.Status
		err    error
		code   string
		retry  bool
	}{
		{replay.StatusCancelled, nil, CodeReplayInterrupted, true},
		{replay.StatusFailed, nil, CodeReplayFailed, true},
		{"", replay.ErrExpired, CodeReplayExpired, false},
	} {
		f.status, f.err = c.status, c.err
		_, err := r.Execute(t.Context(), task(in, 1))
		if got, retry := code(t, err); got != c.code || retry != c.retry {
			t.Errorf("%s/%v: %s (retryable %v); want %s (%v)", c.status, c.err, got, retry, c.code, c.retry)
		}
	}
	if _, err := r.Execute(t.Context(), task(`{"mode":"nope"}`, 1)); err == nil {
		t.Error("an invalid replay spec was accepted")
	} else if c, retry := code(t, err); retry || c != handlers.CodeInvalidInput {
		t.Errorf("invalid spec: %s (retryable %v); want INVALID_INPUT", c, retry)
	}
}

func TestPublishSummary_ReportsConvergence(t *testing.T) {
	t.Parallel()
	from := now.Add(-time.Hour).Truncate(5 * time.Minute)
	ticks := []domain.Tick{{EventID: "a", Symbol: "ACME", Price: dec("10"), Size: dec("1"), EventTime: from.Add(time.Second), Source: "synthetic"}}
	rows, err := digest.FromTicks(ticks, from)
	if err != nil {
		t.Fatal(err)
	}
	batch := Batch{Spec: GenerateSpec{Symbols: []string{"ACME"}}, From: from, To: from.Add(time.Minute), ExpectedDigest: digest.Sum(rows)}
	raw, _ := json.Marshal(map[string]any{"batch": batch})
	var read []digest.Row
	s := &Summary{TaskType: TypePublishSummary, Windows: func(_ context.Context, syms []string, f, to, base time.Time) ([]digest.Row, error) {
		if len(syms) != 1 || !f.Equal(from) || !base.Equal(from) || !to.Equal(from.Add(5*time.Minute)) {
			return nil, errors.New("unexpected range")
		}
		return read, nil
	}}
	for _, c := range []struct {
		rows []digest.Row
		want bool
	}{{rows, true}, {nil, false}} {
		read = c.rows
		out, err := s.Execute(t.Context(), task(string(raw), 1))
		if err != nil {
			t.Fatal(err)
		}
		if got := decodeAs[SummaryResult](t, out); got.Converged != c.want || got.Windows != len(c.rows) {
			t.Errorf("summary %+v; want converged %v", got, c.want)
		}
	}
	n := &Summary{TaskType: TypeNotify}
	if out, err := n.Execute(t.Context(), task(`{"failed":"wait_for_catchup"}`, 1)); err != nil || !strings.Contains(string(out), "wait_for_catchup") {
		t.Errorf("notify: %s, %v; want the input echoed", out, err)
	}
}

func TestAIInvestigationPlaceholder_FailsWithoutRetry(t *testing.T) {
	t.Parallel()
	_, err := AIInvestigation{}.Execute(t.Context(), task(`{"question":"why"}`, 1))
	if c, retry := code(t, err); retry || c != CodeAIUnavailable {
		t.Errorf("placeholder: %s (retryable %v); want a non-retryable %s", c, retry, CodeAIUnavailable)
	}
}

func TestHandlers_RegisterEveryType(t *testing.T) {
	t.Parallel()
	r := handlers.NewRegistry()
	for _, h := range All(Deps{}) {
		if err := r.Register(h); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{TypeAIInvestigation, TypeEnsureProcessor, TypeGenerateTicks, TypeNotify, TypePublishSummary,
		TypeQualityCheck, TypeReplayRange, TypeWaitForCatchup}
	if got := r.Types(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("types %v; want %v", got, want)
	}
}
