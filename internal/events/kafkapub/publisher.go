// Package kafkapub is the Kafka outbox.Publisher (task 05.08, FR-KAFKA-03, FR-WF-15, ADR-009):
// the outbox relay hands it the stored 00E §7 envelopes of workflow events, and it publishes
// each to its row's topic (flowforge.workflow-events or flowforge.task-events) keyed by run id,
// with acks=all. Delivery is at least once; consumers dedupe on event_id (Deduper).
// docs/architecture/event-publishing.md.
package kafkapub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/obs/tracing"
	"github.com/daishakpatel/flowforge/internal/outbox"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// HeaderValueDropped is set ("too_large") on a dead letter sent without its value, which Kafka
// could not carry; the event is still in the outbox and workflow_events tables.
const HeaderValueDropped = "value_dropped"

// recordOverhead is room for Kafka's per-record and batch framing within kafka.MaxRecordBytes.
const recordOverhead = 1 << 10

// Producer is the part of *kafka.Producer the Publisher uses.
type Producer interface {
	ProduceEach(ctx context.Context, recs ...*kgo.Record) []error
}

// Publisher implements outbox.Publisher over Kafka. It is safe for concurrent use.
//
// Per key (run id) it keeps the outbox contract: messages go out in slice order, and none counts
// as delivered after one of its key failed. An envelope that is invalid or too large is refused
// before sending (outbox.ErrPermanent) and its key's later messages are not sent; after sending,
// a key's messages that follow a failed one are reported outbox.ErrNotAttempted even if the
// broker took them, so the relay republishes them in order (duplicates, never reordering).
type Publisher struct {
	p   Producer
	reg *events.Registry
}

// NewProducer returns the producer to give New: kafka.NewProducer, except that a done ctx also
// fails records whose request was sent but not answered. franz-go otherwise waits for their
// outcome however long Kafka is away, which would hang the relay past its PublishTimeout (no
// shutdown, no backlog metrics). The price is duplicates, which the outbox allows; order holds,
// since the client bumps its producer epoch and the broker fences the cancelled request.
func NewProducer(cfg kafka.Config, opts ...kgo.Opt) (*kafka.Producer, error) {
	return kafka.NewProducer(cfg, append([]kgo.Opt{kgo.AllowIdempotentProduceCancellation()}, opts...)...)
}

// New returns a Publisher producing with p and validating envelopes with reg.
func New(p Producer, reg *events.Registry) *Publisher { return &Publisher{p: p, reg: reg} }

var _ outbox.Publisher = (*Publisher)(nil)

// Publish implements outbox.Publisher: nil when every message was delivered, else an
// *outbox.Results with each message's outcome.
func (pub *Publisher) Publish(ctx context.Context, msgs []outbox.Message) error {
	res := make([]error, len(msgs))
	blocked := map[string]bool{}
	var recs []*kgo.Record
	sent := map[int]int{} // message index → record index
	for i, m := range msgs {
		if blocked[m.Key] {
			res[i] = outbox.ErrNotAttempted
			continue
		}
		r, err := pub.record(m)
		if err != nil {
			res[i], blocked[m.Key] = err, true
			continue
		}
		sent[i] = len(recs)
		recs = append(recs, r)
	}
	var errs []error
	if len(recs) > 0 {
		spans := publishSpans(ctx, recs)
		errs = pub.p.ProduceEach(ctx, recs...)
		pub.shedRefused(ctx, recs, errs)
		for i, span := range spans {
			if span != nil {
				tracing.Fail(span, errs[i])
				span.End()
			}
		}
	}
	failed := map[string]bool{}
	for i, m := range msgs { // in order: a key's first failure holds back the rest of the key
		j, wasSent := sent[i]
		switch {
		case !wasSent:
			failed[m.Key] = true
		case failed[m.Key]:
			res[i] = outbox.ErrNotAttempted // the broker may have it; it is published again, in order
		case errs[j] != nil:
			res[i], failed[m.Key] = classify(errs[j]), true
		}
	}
	if slices.ContainsFunc(res, func(e error) bool { return e != nil }) {
		return &outbox.Results{Errs: res}
	}
	return nil
}

// publishSpans starts a kafka.publish span for each record that carries its event's
// traceparent, as a child of that event's trace (08.01): the relay's own work belongs to no run.
func publishSpans(ctx context.Context, recs []*kgo.Record) []trace.Span {
	spans := make([]trace.Span, len(recs))
	for i, r := range recs {
		if tp, ok := kafka.Header(r, kafka.HeaderTraceparent); ok {
			_, spans[i] = tracing.Tracer().Start(tracing.WithTraceparent(ctx, tp), "kafka.publish",
				trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
					attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", r.Topic)))
		}
	}
	return spans
}

// shedRefused sends the dead letters the broker refused as too large (its limit may be below the
// client's) again without their value, so they cannot hold up their run for good.
func (pub *Publisher) shedRefused(ctx context.Context, recs []*kgo.Record, errs []error) {
	var again []*kgo.Record
	var at []int
	for i, r := range recs {
		_, dead := kafka.Header(r, outbox.HeaderDLQReason)
		if dead && r.Value != nil && errs[i] != nil && errors.Is(classify(errs[i]), outbox.ErrPermanent) {
			again, at = append(again, shed(r)), append(at, i)
		}
	}
	if len(again) == 0 {
		return
	}
	for j, err := range pub.p.ProduceEach(ctx, again...) {
		errs[at[j]] = err
	}
}

// shed returns r without its value, saying so in HeaderValueDropped.
func shed(r *kgo.Record) *kgo.Record {
	out := &kgo.Record{Topic: r.Topic, Key: r.Key, Headers: r.Headers}
	kafka.SetHeader(out, HeaderValueDropped, "too_large")
	return out
}

// record builds m's Kafka record: the envelope as value, keyed by run id, with m's headers and the
// envelope's stored traceparent. An event is validated (envelope.v1 and flowforge_event.v1) and
// size-checked first; a dead letter is sent as is, without its value when too large.
func (pub *Publisher) record(m outbox.Message) (*kgo.Record, error) {
	r := &kgo.Record{Topic: m.Topic, Key: []byte(m.Key), Value: m.Value}
	for _, k := range slices.Sorted(maps.Keys(m.Headers)) {
		kafka.SetHeader(r, k, m.Headers[k])
	}
	tooLarge := len(m.Key)+len(m.Value)+headerBytes(m.Headers)+recordOverhead > kafka.MaxRecordBytes
	if _, dead := m.Headers[outbox.HeaderDLQReason]; dead {
		if tooLarge {
			r = shed(r)
		}
		return r, nil
	}
	if tooLarge {
		return nil, fmt.Errorf("%w: too_large: %d bytes, limit %d", outbox.ErrPermanent, len(m.Value), kafka.MaxRecordBytes-recordOverhead)
	}
	for _, schema := range []string{"envelope.v1", "flowforge_event.v1"} {
		if err := pub.reg.Validate(schema, m.Value); err != nil {
			return nil, fmt.Errorf("%w: schema_invalid: %w", outbox.ErrPermanent, err)
		}
	}
	var env struct {
		Trace string `json:"trace"`
	}
	if err := json.Unmarshal(m.Value, &env); err == nil && env.Trace != "" {
		kafka.SetHeader(r, kafka.HeaderTraceparent, env.Trace) // the state change's trace, not the relay's
	}
	return r, nil
}

func headerBytes(h map[string]string) int {
	n := 0
	for k, v := range h {
		n += len(k) + len(v)
	}
	return n
}

// classify marks the broker errors that a retry cannot fix as permanent.
func classify(err error) error {
	if errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.RecordListTooLarge) {
		return fmt.Errorf("%w: too_large: %w", outbox.ErrPermanent, err)
	}
	return err
}
