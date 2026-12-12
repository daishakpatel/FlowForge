package processor

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/daishakpatel/flowforge/internal/kafka"
)

// TestBatchSpan (08.01): a unit's span joins its first record's trace and links the others';
// untraced records make no span.
func TestBatchSpan(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	const a = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	const b = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	rec := func(tp string) *kgo.Record {
		r := &kgo.Record{Topic: "market.ticks"}
		if tp != "" {
			kafka.SetHeader(r, kafka.HeaderTraceparent, tp)
		}
		return r
	}

	if _, span := batchSpan(context.Background(), &unit{recs: []*kgo.Record{rec(""), rec("")}}); span != nil {
		t.Fatal("untraced records made a span")
	}
	// A malformed header ahead of the traced records is skipped, not made the parent.
	_, span := batchSpan(context.Background(), &unit{recs: []*kgo.Record{rec(""), rec("garbage"), rec(a), rec(a), rec(b)}})
	if span == nil {
		t.Fatal("traced records made no span")
	}
	span.End()
	got := exp.GetSpans()
	if len(got) != 1 {
		t.Fatalf("%d spans, want 1 per unit (never one per tick)", len(got))
	}
	s := got[0]
	if s.Name != "processor.batch" || s.SpanContext.TraceID().String() != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("span %q in trace %s", s.Name, s.SpanContext.TraceID())
	}
	if len(s.Links) != 1 || s.Links[0].SpanContext.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("links %v, want the one other trace", s.Links)
	}
}
