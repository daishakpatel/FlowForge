// Package outbox publishes the transactional outbox (task 03.07, ADR-009, FR-WF-15). State changes
// insert an outbox row in their own transaction (events.Recorder); RelayLoop, on the leader,
// hands the rows to a Publisher in id order and marks the delivered ones. Delivery is at least
// once and ordered per key (the run id); consumers dedupe on event_id.
//
// The Publisher is chosen by FF_EVENT_PUBLISHER: log (LogPublisher), none (DiscardPublisher) or
// kafka (kafkapub.Publisher, 05.08). RelayLoop does not change when the publisher does.
package outbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
)

// Message is one outbox row to publish.
type Message struct {
	Topic   string            // flowforge.workflow-events or flowforge.task-events (00E §7)
	Key     string            // the run id: a run's messages share a partition and stay ordered
	Value   []byte            // the 00E §7 envelope JSON
	Headers map[string]string // HeaderEventID
}

// HeaderEventID carries the envelope's event_id, the consumers' dedupe key.
const HeaderEventID = "event_id"

// Dead-letter headers (task 05.08). A message carrying HeaderDLQReason is a dead letter: the
// original envelope (which may be invalid) bound for the DLQ topic, which a Publisher sends as is.
const (
	HeaderDLQReason   = "dlq_reason"   // why it was dead-lettered: the last error, clipped
	HeaderSourceTopic = "source_topic" // the topic it was meant for
	HeaderAttempts    = "attempts"     // publish attempts made before it was dead-lettered
)

// Publisher delivers messages, for example to Kafka (kafkapub, 05.08).
//
// Contract, which RelayLoop's ordering and at-least-once guarantees rely on:
//   - Messages with the same Key are delivered in slice order, and none is delivered after one of
//     the same Key failed.
//   - Publish returns nil when every message was delivered. When only the first n were, it
//     returns a *PartialError with Published = n. When some keys failed and others did not, it
//     returns a *Results with each message's outcome, so one key's failure does not hold back
//     the others. Any other error means no message can be assumed delivered: all are retried, so
//     some may arrive twice.
//   - Publish honors ctx; RelayLoop bounds it with its PublishTimeout.
type Publisher interface {
	Publish(ctx context.Context, msgs []Message) error
}

// PartialError reports that only the first Published messages of a batch were delivered.
type PartialError struct {
	Published int
	Err       error
}

func (e *PartialError) Error() string {
	return fmt.Sprintf("published %d messages, then: %v", e.Published, e.Err)
}

func (e *PartialError) Unwrap() error { return e.Err }

// Delivered returns how many leading messages of a batch of n the result of Publish says were
// delivered: n for nil, PartialError.Published (clamped to 0..n) for a partial failure, the
// leading delivered messages of a Results, else 0.
func Delivered(err error, n int) int {
	for i, e := range Outcomes(err, n) {
		if e != nil {
			return i
		}
	}
	return n
}

// Per-message failures (task 05.08).
var (
	// ErrPermanent is wrapped by a message's error when publishing it again cannot succeed (an
	// invalid envelope, a record too large). After MaxAttempts the relay dead-letters it.
	ErrPermanent = errors.New("permanent publish failure")
	// ErrNotAttempted is a message's error when it was not delivered because an earlier message
	// of its key failed (or was delivered only after one did): keeping the key's order. It does
	// not count as an attempt.
	ErrNotAttempted = errors.New("not attempted: an earlier message of its key failed")
)

// Results reports each message's outcome of one Publish call: Errs[i] is nil when msgs[i] was
// delivered. A Publisher returns it when some messages failed, so that the relay marks every
// delivered message, not only a prefix, and a failing key does not hold up the others.
type Results struct {
	Errs []error // one per message
}

func (r *Results) Error() string {
	failed := 0
	var first error
	for _, e := range r.Errs {
		if e != nil {
			failed++
			first = cmp.Or(first, e)
		}
	}
	return fmt.Sprintf("%d of %d messages not delivered; first: %v", failed, len(r.Errs), first)
}

// Outcomes returns one outcome per message of a batch of n from the result of Publish: all nil
// for nil; nil for a PartialError's prefix, its error for the next message and ErrNotAttempted
// for the rest; a Results' own errors; and the error for every message otherwise (including a
// Results of the wrong length, a bug).
func Outcomes(err error, n int) []error {
	out := make([]error, n)
	if err == nil {
		return out
	}
	var rs *Results
	if errors.As(err, &rs) && len(rs.Errs) == n {
		copy(out, rs.Errs)
		return out
	}
	var pe *PartialError
	if errors.As(err, &pe) && rs == nil {
		for i := max(0, pe.Published); i < n; i++ {
			out[i] = ErrNotAttempted
		}
		if i := max(0, pe.Published); i < n {
			out[i] = err
		}
		return out
	}
	for i := range out {
		out[i] = err
	}
	return out
}
