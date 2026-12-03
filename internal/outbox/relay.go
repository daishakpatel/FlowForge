package outbox

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/logging"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/scheduler"
	"github.com/daishakpatel/flowforge/internal/testutil/failpoint"
)

// Relay defaults (task 03.07 §4; 05.08 for the dead letters).
const (
	DefaultBatch          = 500
	DefaultPublishTimeout = 10 * time.Second
	DefaultMaxAttempts    = 10              // FF_OUTBOX_MAX_ATTEMPTS
	TopicDLQ              = "flowforge.dlq" // 00E §7: events the relay could not publish
)

// maxErrorLen bounds the error text stored with a failed row and sent with a dead letter.
const maxErrorLen = 512

// RelayLoop is the leader-gated outbox relay. Each pass:
//
//  1. in a short transaction, assert the scheduler epoch (ADR-003: a deposed leader publishes
//     nothing) and read up to Batch unpublished rows in id order;
//  2. publish them, outside any transaction (task 05.08 §5), bounded by PublishTimeout;
//  3. dead-letter, to DLQTopic, the rows that failed permanently for the MaxAttempts-th time;
//  4. in a second short transaction, assert the epoch again and mark the delivered rows
//     published, count the failed attempts and mark the dead-lettered rows dead.
//
// Only rows the Publisher reports delivered are marked, whatever their place in the batch: a
// failing row holds back only its own key's later rows (the Publisher contract), so one run's
// failure does not block the others. A row delivered but not marked (an acknowledgement lost, a
// crash before step 4, a deposed leader's stale epoch) is published again, so delivery is at
// least once and consumers dedupe on event_id. Without a row lease, two relays overlapping during
// a leadership change publish the same rows, each in id order: duplicates, but a key's first
// copies stay in order. Passes repeat until the backlog is drained or leadership ends.
//
// With Failures, the keys that failed are left out of the next reads until a read is not full, so
// their rows cannot fill every batch and starve the other runs. They are left out by key, never by
// id: a row that becomes visible late (a lower id, committed later) is still read before its
// run's later rows. A pass that delivered something does not count as failed (no backoff).
//
// Failures is optional: without it (03.07) failed attempts are not counted and nothing is
// dead-lettered; transient failures are never dead-lettered, since the DLQ is on the same broker.
type RelayLoop struct {
	DB             persistence.Querier // backlog metrics; may be nil without Metrics
	Tx             persistence.TxManager
	Cluster        persistence.ClusterRepo
	Outbox         persistence.OutboxRepo
	Failures       persistence.OutboxFailureRepo // optional (05.08): attempts and dead letters
	Publisher      Publisher
	Clock          clock.Clock
	Tick           time.Duration
	Batch          int           // rows per pass; 0 means DefaultBatch
	PublishTimeout time.Duration // 0 means DefaultPublishTimeout
	MaxAttempts    int           // a row is dead-lettered on this many permanent failures; 0 means DefaultMaxAttempts
	DLQTopic       string        // "" means TopicDLQ
	Metrics        *Metrics      // optional
	Errors         *prometheus.CounterVec

	blocked []string // keys left out of reads for now (the loop's goroutine only)
}

// maxBlocked bounds the keys left out of reads; past it, reading starts over from all of them.
const maxBlocked = 10_000

var _ scheduler.Loop = (*RelayLoop)(nil)

// Name implements scheduler.Loop.
func (l *RelayLoop) Name() string { return "outbox" }

// Run implements scheduler.Loop: Once every Tick, backing off after failures (scheduler.RunTicking).
func (l *RelayLoop) Run(ctx context.Context, gate scheduler.Gate) error {
	return scheduler.RunTicking(ctx, l.Name(), l.Clock, l.Tick, nil, l.Errors, func(ctx context.Context) error { return l.Once(ctx, gate) })
}

// Once publishes batches until the backlog is drained, a pass fails, or gate stops leading. It
// does nothing when gate is not the leader. It returns a stale epoch, and a publish failure after
// marking what was delivered; but a pass in which some keys failed and others were delivered is
// only logged and counted.
func (l *RelayLoop) Once(ctx context.Context, gate scheduler.Gate) error {
	defer l.observeBacklog(ctx)
	for gate.IsLeader() {
		n, err := l.pass(ctx, gate.Epoch())
		full := n >= l.batch()
		if !full || len(l.blocked) > maxBlocked { // every key not blocked was read: try them all again
			l.blocked = nil
		}
		if err != nil {
			return err
		}
		if !full {
			return nil
		}
	}
	return nil
}

// settled is what a pass learned from its batch's outcomes.
type settled struct {
	delivered []persistence.OutboxView
	failed    []persistence.OutboxFailure // attempted and not delivered
	dead      []int64                     // dead-lettered
	blocked   []string                    // the failed rows' keys
}

// pass publishes one batch and returns how many rows it read.
func (l *RelayLoop) pass(ctx context.Context, epoch int64) (int, error) {
	rows, err := l.read(ctx, epoch)
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	pubErr := l.publish(ctx, rows)
	if err := failpoint.Inject(failpoint.OutboxAfterPublish); err != nil {
		return 0, err // a crash before marking: the batch is published again (at least once)
	}
	s := l.settle(ctx, rows, Outcomes(pubErr, len(rows)))
	at := l.Clock.Now()
	err = l.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := l.Cluster.AssertEpoch(ctx, tx, epoch); err != nil { // ADR-003: same tx as the marks
			return err
		}
		return l.mark(ctx, tx, s, at)
	})
	if err != nil {
		if pubErr != nil { // the publish failed too: report both, and count the failure
			l.observePublished(nil, at, pubErr)
			return 0, errors.Join(err, fmt.Errorf("publish %d outbox rows: %w", len(rows), pubErr))
		}
		return 0, err
	}
	l.observePublished(s.delivered, at, pubErr)
	if l.Metrics != nil {
		l.Metrics.DeadLetters.Add(float64(len(s.dead)))
	}
	if pubErr == nil {
		return len(rows), nil
	}
	pubErr = fmt.Errorf("publish %d outbox rows (%d delivered, %d dead-lettered): %w", len(rows), len(s.delivered), len(s.dead), pubErr)
	var perMessage *Results
	if l.Failures == nil || !errors.As(pubErr, &perMessage) {
		return len(rows), pubErr
	}
	l.blocked = append(l.blocked, s.blocked...)
	if len(s.delivered) == 0 {
		return len(rows), pubErr // nothing got through: back off
	}
	logging.FromContext(ctx).WarnContext(ctx, "some outbox runs are held back by a publish failure",
		"runs", len(s.blocked), "delivered", len(s.delivered), "dead_lettered", len(s.dead))
	return len(rows), nil
}

// read returns up to Batch unpublished rows of keys not blocked, in id order, after asserting the
// epoch.
func (l *RelayLoop) read(ctx context.Context, epoch int64) ([]persistence.OutboxView, error) {
	var rows []persistence.OutboxView
	err := l.Tx.WithTx(ctx, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := l.Cluster.AssertEpoch(ctx, tx, epoch); err != nil { // a deposed leader publishes nothing
			return err
		}
		var err error
		if len(l.blocked) > 0 {
			rows, err = l.Failures.LockUnpublishedExcept(ctx, tx, l.blocked, l.batch())
		} else {
			rows, err = l.Outbox.LockUnpublished(ctx, tx, l.batch())
		}
		return err
	})
	return rows, err
}

// settle sorts a batch by outcome: delivered, held back (ErrNotAttempted: neither marked nor an
// attempt), or failed; the permanent failures on their last attempt are dead-lettered here.
func (l *RelayLoop) settle(ctx context.Context, rows []persistence.OutboxView, outcomes []error) settled {
	var s settled
	var letters []Message
	var letterIDs []int64
	for i, r := range rows {
		e := outcomes[i]
		switch {
		case e == nil:
			s.delivered = append(s.delivered, r)
		case errors.Is(e, ErrNotAttempted):
		default:
			reason, permanent := clip(e.Error()), errors.Is(e, ErrPermanent)
			s.failed = append(s.failed, persistence.OutboxFailure{ID: r.ID, Err: reason, Permanent: permanent})
			s.blocked = append(s.blocked, r.Key)
			if l.Failures != nil && permanent && r.PermanentAttempts+1 >= l.maxAttempts() {
				letters = append(letters, l.deadLetter(r, reason))
				letterIDs = append(letterIDs, r.ID)
			}
		}
	}
	if len(letters) == 0 {
		return s
	}
	err := l.send(ctx, letters)
	for i, e := range Outcomes(err, len(letters)) {
		if e == nil {
			s.dead = append(s.dead, letterIDs[i])
			logging.FromContext(ctx).WarnContext(ctx, "outbox event dead-lettered after permanent publish failures",
				"event_id", letters[i].Headers[HeaderEventID], "topic", letters[i].Headers[HeaderSourceTopic], "attempts", letters[i].Headers[HeaderAttempts])
		}
	}
	if err != nil { // kept in the outbox; dead-lettered on a later pass
		logging.FromContext(ctx).WarnContext(ctx, "outbox dead letters not published; retrying next pass", logging.Err(err))
	}
	return s
}

// deadLetter is r's message to the DLQ topic: the original envelope, with why and where it was going.
func (l *RelayLoop) deadLetter(r persistence.OutboxView, reason string) Message {
	return Message{Topic: l.dlqTopic(), Key: r.Key, Value: r.Envelope, Headers: map[string]string{
		HeaderEventID: r.EventID, HeaderDLQReason: reason, HeaderSourceTopic: r.Topic, HeaderAttempts: strconv.Itoa(r.Attempts + 1),
	}}
}

// mark records a pass's outcomes in tx.
func (l *RelayLoop) mark(ctx context.Context, tx pgx.Tx, s settled, at time.Time) error {
	if len(s.delivered) > 0 {
		ids := make([]int64, len(s.delivered))
		for i, r := range s.delivered {
			ids[i] = r.ID
		}
		if err := l.Outbox.MarkPublished(ctx, tx, ids, at); err != nil {
			return err
		}
	}
	if l.Failures == nil {
		return nil
	}
	if err := l.Failures.RecordFailures(ctx, tx, s.failed); err != nil {
		return err
	}
	return l.Failures.MarkDead(ctx, tx, s.dead, at)
}

func (l *RelayLoop) publish(ctx context.Context, rows []persistence.OutboxView) error {
	msgs := make([]Message, len(rows))
	for i, r := range rows {
		msgs[i] = Message{Topic: r.Topic, Key: r.Key, Value: r.Envelope, Headers: map[string]string{HeaderEventID: r.EventID}}
	}
	return l.send(ctx, msgs)
}

// send publishes msgs, bounded by PublishTimeout.
func (l *RelayLoop) send(ctx context.Context, msgs []Message) error {
	timeout := l.PublishTimeout
	if timeout <= 0 {
		timeout = DefaultPublishTimeout
	}
	pctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return l.Publisher.Publish(pctx, msgs)
}

func (l *RelayLoop) batch() int {
	if l.Batch > 0 {
		return l.Batch
	}
	return DefaultBatch
}

func (l *RelayLoop) maxAttempts() int {
	if l.MaxAttempts > 0 {
		return l.MaxAttempts
	}
	return DefaultMaxAttempts
}

func (l *RelayLoop) dlqTopic() string {
	if l.DLQTopic != "" {
		return l.DLQTopic
	}
	return TopicDLQ
}

// clip returns s's first maxErrorLen characters as valid UTF-8.
func clip(s string) string {
	s = strings.ToValidUTF8(s, "�")
	if r := []rune(s); len(r) > maxErrorLen {
		return string(r[:maxErrorLen])
	}
	return s
}

func (l *RelayLoop) observePublished(rows []persistence.OutboxView, at time.Time, pubErr error) {
	if l.Metrics == nil {
		return
	}
	for _, r := range rows {
		l.Metrics.Lag.Observe(max(0, at.Sub(r.CreatedAt).Seconds()))
	}
	if pubErr != nil {
		l.Metrics.Failures.Inc()
	}
}

// observeBacklog refreshes the backlog gauges; a failed read is only logged, the next pass retries.
func (l *RelayLoop) observeBacklog(ctx context.Context) {
	if l.Metrics == nil {
		return
	}
	if ctx.Err() != nil { // shutting down: no read, no spurious warning
		return
	}
	n, oldest, err := l.Outbox.Backlog(ctx, l.DB)
	if err != nil { // the gauges keep their last values; the next pass retries
		logging.FromContext(ctx).WarnContext(ctx, "outbox backlog unreadable", logging.Err(err))
		return
	}
	l.Metrics.Backlog.Set(float64(n))
	age := 0.0
	if oldest != nil {
		age = max(0, l.Clock.Now().Sub(*oldest).Seconds())
	}
	l.Metrics.OldestAge.Set(age)
}
