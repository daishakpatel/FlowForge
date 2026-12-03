package outbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/scheduler"
)

// failOutbox adds 05.08's attempt counts and dead letters to memOutbox.
type failOutbox struct {
	*memOutbox
	fmu      sync.Mutex
	attempts map[int64]int
	perm     map[int64]int
	lastErr  map[int64]string
	dead     []int64
}

func newFailOutbox(n, keys int) *failOutbox {
	return &failOutbox{memOutbox: newMemOutbox(n, keys), attempts: map[int64]int{}, perm: map[int64]int{}, lastErr: map[int64]string{}}
}

func (s *failOutbox) LockUnpublished(ctx context.Context, tx pgx.Tx, limit int) ([]persistence.OutboxView, error) {
	return s.LockUnpublishedExcept(ctx, tx, nil, limit)
}

func (s *failOutbox) LockUnpublishedExcept(ctx context.Context, tx pgx.Tx, keys []string, limit int) ([]persistence.OutboxView, error) {
	all, err := s.memOutbox.LockUnpublished(ctx, tx, 1<<30)
	s.fmu.Lock()
	defer s.fmu.Unlock()
	var rows []persistence.OutboxView
	for _, r := range all {
		if len(rows) < limit && !slices.Contains(keys, r.Key) {
			r.Attempts, r.PermanentAttempts = s.attempts[r.ID], s.perm[r.ID]
			rows = append(rows, r)
		}
	}
	return rows, err
}

func (s *failOutbox) RecordFailures(_ context.Context, _ pgx.Tx, fs []persistence.OutboxFailure) error {
	s.fmu.Lock()
	defer s.fmu.Unlock()
	for _, f := range fs {
		s.attempts[f.ID]++
		if f.Permanent {
			s.perm[f.ID]++
		}
		s.lastErr[f.ID] = f.Err
	}
	return nil
}

func (s *failOutbox) MarkDead(ctx context.Context, tx pgx.Tx, ids []int64, at time.Time) error {
	s.fmu.Lock()
	s.dead = append(s.dead, ids...)
	s.fmu.Unlock()
	return s.MarkPublished(ctx, tx, ids, at)
}

func (s *failOutbox) attemptsOf(id int64) int {
	s.fmu.Lock()
	defer s.fmu.Unlock()
	return s.attempts[id]
}

// rulePublisher keeps the Publisher contract per key and fails the messages named in fail (by
// event id); later messages of their key are ErrNotAttempted. Dead letters fail with dlqErr.
type rulePublisher struct {
	MemoryPublisher
	mu     sync.Mutex
	fail   map[string]error
	dlqErr error
}

func (p *rulePublisher) set(id string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		delete(p.fail, id)
		return
	}
	p.fail[id] = err
}

func (p *rulePublisher) Publish(ctx context.Context, msgs []Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	res := make([]error, len(msgs))
	blocked := map[string]bool{}
	var ok []Message
	for i, m := range msgs {
		_, dead := m.Headers[HeaderDLQReason]
		switch {
		case dead && p.dlqErr != nil:
			res[i] = p.dlqErr
		case dead:
			ok = append(ok, m)
		case blocked[m.Key]:
			res[i] = ErrNotAttempted
		case p.fail[m.Headers[HeaderEventID]] != nil:
			res[i], blocked[m.Key] = p.fail[m.Headers[HeaderEventID]], true
		default:
			ok = append(ok, m)
		}
	}
	_ = p.MemoryPublisher.Publish(ctx, ok) // fails only on a done ctx
	if slices.ContainsFunc(res, func(e error) bool { return e != nil }) {
		return &Results{Errs: res}
	}
	return nil
}

var (
	errBroker = errors.New("broker unavailable")
	errSchema = fmt.Errorf("%w: schema_invalid: payload/status: not one of the allowed values", ErrPermanent)
)

func newFailRelay(t *testing.T, s *failOutbox, p Publisher, maxAttempts int) *RelayLoop {
	t.Helper()
	r, _ := newRelay(s.memOutbox, p, 500)
	r.Outbox, r.Failures, r.MaxAttempts, r.DLQTopic = s, s, maxAttempts, "test.dlq"
	m, err := NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	r.Metrics = m
	return r
}

// TestRelay_MarksEveryDeliveredRowAndHoldsOnlyTheFailingRun (task 05.08 §4): a failing row of run
// 00 holds back run 00's later rows (head of line) while run 01's rows, even those after it in id
// order, are delivered and marked; the failure is counted, the held row is not an attempt.
func TestRelay_MarksEveryDeliveredRowAndHoldsOnlyTheFailingRun(t *testing.T) {
	t.Parallel()
	s := newFailOutbox(6, 2) // run_00: rows 1, 3, 5; run_01: rows 2, 4, 6
	p := &rulePublisher{fail: map[string]error{"evt_0003": errBroker}}
	r := newFailRelay(t, s, p, 10)
	if err := r.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil {
		t.Fatalf("a pass that delivers rows must not back off: %v", err)
	}
	if got := promtest.ToFloat64(r.Metrics.Failures); got != 1 {
		t.Errorf("failures metric %v; want 1", got)
	}
	if got := fmt.Sprint(s.marked()); got != "[1 2 4 6]" {
		t.Fatalf("marked %s; want [1 2 4 6]", got)
	}
	if s.attemptsOf(3) != 1 || s.attemptsOf(5) != 0 {
		t.Errorf("attempts: row 3 %d, row 5 %d; want 1 (failed) and 0 (held back)", s.attemptsOf(3), s.attemptsOf(5))
	}
	p.set("evt_0003", nil)
	if err := r.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil {
		t.Fatal(err)
	}
	checkOrderAndDedupe(t, p.Messages(), 6)
}

// TestRelay_DeadLettersAPermanentFailureAfterMaxAttempts (§4): a row failing permanently goes to
// the DLQ topic on its MaxAttempts-th attempt, with why, where it was going and how many
// attempts, and is marked dead; then its run's held rows go out.
func TestRelay_DeadLettersAPermanentFailureAfterMaxAttempts(t *testing.T) {
	t.Parallel()
	s := newFailOutbox(4, 2) // run_00: rows 1, 3
	p := &rulePublisher{fail: map[string]error{"evt_0001": errSchema}}
	r := newFailRelay(t, s, p, 3)
	for pass := 1; pass <= 3; pass++ {
		_ = r.Once(t.Context(), scheduler.AlwaysLeader{}) // reports the failure; the relay retries
		if dead := len(s.dead) > 0; dead != (pass == 3) {
			t.Fatalf("pass %d: dead %v; want dead only on attempt 3", pass, s.dead)
		}
	}
	var dlq []Message
	for _, m := range p.Messages() {
		if m.Topic == "test.dlq" {
			dlq = append(dlq, m)
		}
	}
	if len(dlq) != 1 {
		t.Fatalf("%d dead letters; want 1", len(dlq))
	}
	d := dlq[0]
	if d.Key != "run_00" || string(d.Value) != `{}` || d.Headers[HeaderEventID] != "evt_0001" || d.Headers[HeaderSourceTopic] != "flowforge.task-events" ||
		d.Headers[HeaderAttempts] != "3" || !strings.Contains(d.Headers[HeaderDLQReason], "schema_invalid") {
		t.Errorf("dead letter %+v; want run_00's envelope with its event id, source topic, 3 attempts and the reason", d)
	}
	if got := promtest.ToFloat64(r.Metrics.DeadLetters); got != 1 {
		t.Errorf("dead letters metric %v; want 1", got)
	}
	if err := r.Once(t.Context(), scheduler.AlwaysLeader{}); err != nil { // run_00's row 3 now goes out
		t.Fatal(err)
	}
	if got := fmt.Sprint(s.marked()); got != "[1 2 3 4]" {
		t.Errorf("marked %s; want every row (1 dead)", got)
	}
}

// TestRelay_TransientFailuresAreNeverDeadLettered: a broker outage is retried for as long as it
// lasts (the backlog grows), never dead-lettered: the DLQ is on the same broker.
func TestRelay_TransientFailuresAreNeverDeadLettered(t *testing.T) {
	t.Parallel()
	s := newFailOutbox(2, 1)
	p := &rulePublisher{fail: map[string]error{"evt_0001": errBroker}}
	r := newFailRelay(t, s, p, 2)
	for range 5 {
		_ = r.Once(t.Context(), scheduler.AlwaysLeader{})
	}
	if len(s.dead) != 0 || s.attemptsOf(1) != 5 || len(s.marked()) != 0 {
		t.Errorf("dead %v, attempts %d, marked %v; want none dead, 5 attempts, nothing marked", s.dead, s.attemptsOf(1), s.marked())
	}
	if got := promtest.ToFloat64(r.Metrics.Backlog); got != 2 {
		t.Errorf("backlog %v; want 2", got)
	}
}

// TestRelay_FailedDeadLetterKeepsTheRow: if the dead letter itself cannot be published, the row
// stays in the outbox (not dead, not marked), to be dead-lettered on a later pass.
func TestRelay_FailedDeadLetterKeepsTheRow(t *testing.T) {
	t.Parallel()
	s := newFailOutbox(1, 1)
	p := &rulePublisher{fail: map[string]error{"evt_0001": errSchema}, dlqErr: errBroker}
	r := newFailRelay(t, s, p, 1)
	if err := r.Once(t.Context(), scheduler.AlwaysLeader{}); err == nil {
		t.Fatal("no error reported")
	}
	if len(s.dead) != 0 || len(s.marked()) != 0 || s.attemptsOf(1) != 1 {
		t.Errorf("dead %v, marked %v, attempts %d; want the row kept, 1 attempt", s.dead, s.marked(), s.attemptsOf(1))
	}
}

// TestRelay_StuckRunsDoNotStarveOthers (05.08 review): more stuck rows than a batch holds, all
// ahead of a healthy run's. The blocked runs are left out of the next reads, so the healthy rows
// go out, within a few passes even when whole batches fail; and the stuck ones are tried again.
func TestRelay_StuckRunsDoNotStarveOthers(t *testing.T) {
	t.Parallel()
	s := newFailOutbox(21, 1)
	p := &rulePublisher{fail: map[string]error{}}
	for i := range s.rows { // rows 1-20: 10 stuck runs of 2; row 21: a healthy run
		s.rows[i].Key = fmt.Sprintf("stuck_%02d", i/2)
		p.fail[s.rows[i].EventID] = errBroker
	}
	s.rows[20].Key = "healthy"
	p.set("evt_0021", nil)
	r := newFailRelay(t, s, p, 10)
	r.Batch = 4
	for pass := 0; len(s.marked()) == 0; pass++ {
		if pass > 6 {
			t.Fatal("the healthy run is starved")
		}
		_ = r.Once(t.Context(), scheduler.AlwaysLeader{}) // whole-batch failures are reported (backoff)
	}
	if got := fmt.Sprint(s.marked()); got != "[21]" {
		t.Fatalf("marked %s; want the healthy row", got)
	}
	for i := range 20 {
		p.set(fmt.Sprintf("evt_%04d", i+1), nil)
	}
	for range 3 {
		_ = r.Once(t.Context(), scheduler.AlwaysLeader{})
	}
	if n := len(s.marked()); n != 21 {
		t.Errorf("%d rows marked after recovery; want 21", n)
	}
	checkOrderAndDedupe(t, p.Messages(), 21)
}

// TestRelay_OutageAttemptsDoNotCountTowardDeadLettering (05.08 review): only permanent failures
// count toward MaxAttempts, so a long outage does not use up a row's tries.
func TestRelay_OutageAttemptsDoNotCountTowardDeadLettering(t *testing.T) {
	t.Parallel()
	s := newFailOutbox(1, 1)
	p := &rulePublisher{fail: map[string]error{"evt_0001": errBroker}}
	r := newFailRelay(t, s, p, 2)
	for range 5 {
		_ = r.Once(t.Context(), scheduler.AlwaysLeader{})
	}
	p.set("evt_0001", errSchema)
	_ = r.Once(t.Context(), scheduler.AlwaysLeader{})
	if len(s.dead) != 0 {
		t.Fatal("dead-lettered on its first permanent failure")
	}
	_ = r.Once(t.Context(), scheduler.AlwaysLeader{})
	if len(s.dead) != 1 || s.attemptsOf(1) != 7 {
		t.Errorf("dead %v, attempts %d; want dead on the second permanent failure, 7 attempts", s.dead, s.attemptsOf(1))
	}
}
