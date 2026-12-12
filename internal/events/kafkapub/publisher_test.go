package kafkapub_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/outbox"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

func TestMain(m *testing.M) { tc.LeakCheck(m) }

const trace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

// envelope is a valid task.queued event of run as events.Recorder stores it; taskKey sizes it.
func envelope(id, run, taskKey string) []byte {
	return fmt.Appendf(nil, `{"event_id":%q,"event_type":"task.queued","event_version":1,"occurred_at":"2026-12-01T10:00:00Z",`+
		`"producer":"flowforge-scheduler","correlation_id":%q,"aggregate_id":"task_1","trace":%q,`+
		`"payload":{"run_id":%q,"task_id":"task_1","task_key":%q,"status":"QUEUED","attempt_count":0}}`, id, run, trace, run, taskKey)
}

func msg(id, run string) outbox.Message {
	return outbox.Message{Topic: "flowforge.task-events", Key: run, Value: envelope(id, run, "k"), Headers: map[string]string{outbox.HeaderEventID: id}}
}

// fakeProducer acknowledges every record unless fail says otherwise.
type fakeProducer struct {
	mu   sync.Mutex
	got  []*kgo.Record
	fail func(r *kgo.Record) error
}

func (f *fakeProducer) ProduceEach(_ context.Context, recs ...*kgo.Record) []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	errs := make([]error, len(recs))
	for i, r := range recs {
		f.got = append(f.got, r)
		if f.fail != nil {
			errs[i] = f.fail(r)
		}
	}
	return errs
}

func (f *fakeProducer) sent() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	for _, r := range f.got {
		id, _ := kafka.Header(r, outbox.HeaderEventID)
		ids = append(ids, id)
	}
	return ids
}

func newPublisher(t *testing.T, p kafkapub.Producer) *kafkapub.Publisher {
	t.Helper()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	return kafkapub.New(p, reg)
}

// outcomes asserts Publish's per-message result: nil for delivered, else an error wrapping want
// (any error, for a want that wraps nothing in particular).
func outcomes(t *testing.T, err error, want ...error) {
	t.Helper()
	got := outbox.Outcomes(err, len(want))
	for i := range want {
		if (want[i] == nil) != (got[i] == nil) || (want[i] != nil && !errors.Is(want[i], errAny) && !errors.Is(got[i], want[i])) {
			t.Errorf("message %d: %v, want %v (Publish returned %v)", i, got[i], want[i], err)
		}
	}
}

var errAny = errors.New("any error")

func TestPublisher_PublishesEnvelopesKeyedByRunWithTheirTrace(t *testing.T) {
	t.Parallel()
	f := &fakeProducer{}
	if err := newPublisher(t, f).Publish(t.Context(), []outbox.Message{msg("evt_1", "run_1"), msg("evt_2", "run_2")}); err != nil {
		t.Fatal(err)
	}
	if len(f.got) != 2 {
		t.Fatalf("%d records; want 2", len(f.got))
	}
	r := f.got[0]
	id, _ := kafka.Header(r, outbox.HeaderEventID)
	tp, _ := kafka.Header(r, kafka.HeaderTraceparent)
	if r.Topic != "flowforge.task-events" || string(r.Key) != "run_1" || string(r.Value) != string(envelope("evt_1", "run_1", "k")) || id != "evt_1" || tp != trace {
		t.Errorf("record topic %s key %s event_id %s traceparent %q; want the row's topic, run_1, evt_1 and the stored trace", r.Topic, r.Key, id, tp)
	}
}

// TestPublisher_SpansEachPublishInItsEventsTrace (08.01): not parallel, the provider is global.
func TestPublisher_SpansEachPublishInItsEventsTrace(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	f := &fakeProducer{}
	if err := newPublisher(t, f).Publish(t.Context(), []outbox.Message{msg("evt_1", "run_1")}); err != nil {
		t.Fatal(err)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Name != "kafka.publish" || spans[0].SpanContext.TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
		t.Fatalf("spans %v; want one kafka.publish in the event's trace", spans)
	}
}

// TestPublisher_InvalidEnvelopeIsPermanentAndHoldsOnlyItsRun (task 05.08 §4): a schema-invalid
// envelope fails for good, its run's later events are not sent (head of line), and other runs go on.
func TestPublisher_InvalidEnvelopeIsPermanentAndHoldsOnlyItsRun(t *testing.T) {
	t.Parallel()
	bad := msg("evt_a2", "run_a")
	bad.Value = []byte(strings.Replace(string(bad.Value), "task.queued", "task.exploded", 1))
	f := &fakeProducer{}
	err := newPublisher(t, f).Publish(t.Context(), []outbox.Message{msg("evt_a1", "run_a"), bad, msg("evt_a3", "run_a"), msg("evt_b1", "run_b")})
	outcomes(t, err, nil, outbox.ErrPermanent, outbox.ErrNotAttempted, nil)
	if got := strings.Join(f.sent(), ","); got != "evt_a1,evt_b1" {
		t.Errorf("sent %s; want evt_a1,evt_b1", got)
	}
}

func TestPublisher_TooLargeIsPermanent(t *testing.T) {
	t.Parallel()
	big := msg("evt_big", "run_a")
	big.Value = envelope("evt_big", "run_a", strings.Repeat("k", kafka.MaxRecordBytes))
	f := &fakeProducer{}
	err := newPublisher(t, f).Publish(t.Context(), []outbox.Message{big, msg("evt_b1", "run_b")})
	outcomes(t, err, outbox.ErrPermanent, nil)
	if got := strings.Join(f.sent(), ","); got != "evt_b1" {
		t.Errorf("sent %s; want only evt_b1", got)
	}
}

// TestPublisher_ProduceFailureStopsItsRunAfterIt: a record the broker refused fails (transiently,
// or for good when too large), and later records of its run count as not delivered even when the
// broker took them, so the relay keeps the run's order.
func TestPublisher_ProduceFailureStopsItsRunAfterIt(t *testing.T) {
	t.Parallel()
	f := &fakeProducer{fail: func(r *kgo.Record) error {
		switch id, _ := kafka.Header(r, outbox.HeaderEventID); id {
		case "evt_a1":
			return errors.New("kafka produce: NOT_LEADER_FOR_PARTITION")
		case "evt_c1":
			return fmt.Errorf("kafka produce: %w", kerr.MessageTooLarge)
		}
		return nil
	}}
	err := newPublisher(t, f).Publish(t.Context(), []outbox.Message{msg("evt_a1", "run_a"), msg("evt_b1", "run_b"), msg("evt_a2", "run_a"), msg("evt_c1", "run_c")})
	outcomes(t, err, errAny, nil, outbox.ErrNotAttempted, outbox.ErrPermanent)
	if errors.Is(outbox.Outcomes(err, 4)[0], outbox.ErrPermanent) {
		t.Error("a broker error is not permanent")
	}
}

// TestPublisher_DeadLettersSkipValidationAndShedOversizeValues: a DLQ message (it carries
// HeaderDLQReason) is sent as is, even if invalid; one too large goes without its value.
func TestPublisher_DeadLettersSkipValidationAndShedOversizeValues(t *testing.T) {
	t.Parallel()
	dead := outbox.Message{Topic: "flowforge.dlq", Key: "run_a", Value: []byte(`{"not":"an envelope"}`),
		Headers: map[string]string{outbox.HeaderEventID: "evt_1", outbox.HeaderDLQReason: "schema_invalid"}}
	huge := dead
	huge.Value = make([]byte, kafka.MaxRecordBytes+1)
	f := &fakeProducer{}
	if err := newPublisher(t, f).Publish(t.Context(), []outbox.Message{dead, huge}); err != nil {
		t.Fatal(err)
	}
	if string(f.got[0].Value) != `{"not":"an envelope"}` || f.got[1].Value != nil {
		t.Errorf("values %q, %d bytes; want the original, then none", f.got[0].Value, len(f.got[1].Value))
	}
	if v, _ := kafka.Header(f.got[1], kafkapub.HeaderValueDropped); v != "too_large" {
		t.Errorf("dropped value header %q; want too_large", v)
	}
}

// TestPublisher_DeadLetterTheBrokerRefusesGoesWithoutItsValue (05.08 review): the topic's own size
// limit may be below the client's; the dead letter is sent again without its value, or its run
// would be stuck for good.
func TestPublisher_DeadLetterTheBrokerRefusesGoesWithoutItsValue(t *testing.T) {
	t.Parallel()
	f := &fakeProducer{fail: func(r *kgo.Record) error {
		if r.Value != nil {
			return fmt.Errorf("kafka produce: %w", kerr.MessageTooLarge)
		}
		return nil
	}}
	dead := outbox.Message{Topic: "flowforge.dlq", Key: "run_a", Value: []byte(`{}`),
		Headers: map[string]string{outbox.HeaderEventID: "evt_1", outbox.HeaderDLQReason: "too_large"}}
	if err := newPublisher(t, f).Publish(t.Context(), []outbox.Message{dead}); err != nil {
		t.Fatal(err)
	}
	last := f.got[len(f.got)-1]
	if v, _ := kafka.Header(last, kafkapub.HeaderValueDropped); last.Value != nil || v != "too_large" {
		t.Errorf("last dead letter: %d bytes, %s=%q; want no value, too_large", len(last.Value), kafkapub.HeaderValueDropped, v)
	}
}
