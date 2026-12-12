// Package tracing sets up OpenTelemetry tracing for the Go services and carries a run's trace
// across process boundaries (task 08.01, ADR-018, docs/architecture/tracing.md).
//
// Spans go over OTLP gRPC through a batch processor that never blocks the caller: when the
// collector is down, spans are dropped and counted (flowforge_otel_dropped_spans_total), and the
// service carries on. The W3C traceparent is the one format on every hop: HTTP and gRPC headers,
// workflow_runs.trace_context, the worker lease, the event envelope and Kafka headers.
package tracing

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/daishakpatel/flowforge/internal/obs"
)

// Name is the instrumentation scope of every FlowForge span.
const Name = "github.com/daishakpatel/flowforge"

// Config configures Setup.
type Config struct {
	Endpoint    string  // OTLP gRPC endpoint (http://host:4317); empty turns exporting off
	SampleRatio float64 // root spans kept, 0–1; a remote parent's decision always wins
	Service     string  // service.name, e.g. flowforge-api
	Version     string  // service.version
	Instance    string  // service.instance.id: node or worker id, or the host name
}

// Setup installs the global tracer provider and the W3C propagator, and registers the
// dropped-span counter on reg. The returned shutdown flushes what is buffered; call it once at
// exit. With no endpoint nothing is recorded, but traceparents still propagate.
func Setup(ctx context.Context, cfg Config, reg *obs.Registry) (shutdown func(context.Context) error, err error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	dropped, err := reg.Counter(prometheus.CounterOpts{
		Name: "flowforge_otel_dropped_spans_total",
		Help: "Spans not delivered to the trace collector (it was unreachable or refused them).",
	})
	if err != nil {
		return nil, err
	}
	if cfg.Endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT %q is not a URL with a host", cfg.Endpoint)
	}
	opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(u.Host), otlptracegrpc.WithTimeout(5 * time.Second),
		otlptracegrpc.WithRetry(otlptracegrpc.RetryConfig{Enabled: false})} // best effort: a failed batch is counted and dropped
	if u.Scheme != "https" {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	exp, err := otlptracegrpc.New(ctx, opts...) // connects lazily: a down collector is not an error here
	if err != nil {
		return nil, fmt.Errorf("trace exporter: %w", err)
	}
	res := resource.NewSchemaless(
		semconv.ServiceName(cfg.Service), semconv.ServiceVersion(cfg.Version), semconv.ServiceInstanceID(cfg.Instance),
	)
	tp := NewProvider(&countingExporter{SpanExporter: exp, dropped: dropped.WithLabelValues()}, cfg.SampleRatio, res)
	otel.SetTracerProvider(tp)
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {})) // export errors are counted, not logged per batch
	return tp.Shutdown, nil
}

// Start is Setup for a binary's main: the instance defaults to the host name, and stop flushes
// the spans still queued, for up to 5 s, ignoring a collector that is down.
func Start(ctx context.Context, cfg Config, reg *obs.Registry) (stop func(), err error) {
	if cfg.Instance == "" {
		cfg.Instance, _ = os.Hostname()
	}
	shutdown, err := Setup(ctx, cfg, reg)
	if err != nil {
		return nil, err
	}
	return func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = shutdown(sctx)
	}, nil
}

// NewProvider is the provider Setup installs around exp; tests pass an in-memory exporter.
func NewProvider(exp sdktrace.SpanExporter, ratio float64, res *resource.Resource) *sdktrace.TracerProvider {
	return sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp, sdktrace.WithMaxQueueSize(4096)), // drops, never blocks, when full
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
		sdktrace.WithResource(res),
	)
}

// countingExporter counts the spans of every batch the collector did not take.
type countingExporter struct {
	sdktrace.SpanExporter
	dropped prometheus.Counter
}

func (e *countingExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	err := e.SpanExporter.ExportSpans(ctx, spans)
	if err != nil {
		e.dropped.Add(float64(len(spans)))
	}
	return err
}

// Tracer returns the FlowForge tracer of the global provider.
func Tracer() trace.Tracer { return otel.Tracer(Name) }

// Traceparent returns the W3C traceparent of ctx's span, or "" when ctx has none.
func Traceparent(ctx context.Context) string {
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, c)
	return c["traceparent"]
}

// WithTraceparent returns ctx with tp as its remote parent span; an empty or malformed tp
// leaves ctx as it is.
func WithTraceparent(ctx context.Context, tp string) context.Context {
	if tp == "" {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": tp})
}

// Link returns a span link to tp, and false when tp is not a valid traceparent.
func Link(ctx context.Context, tp string) (trace.Link, bool) {
	// Parsed on its own: when tp is empty or malformed, ctx's own span must not become the link.
	sc := trace.SpanContextFromContext(WithTraceparent(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), tp))
	return trace.Link{SpanContext: sc}, sc.IsValid()
}

// maxErrorText bounds the error message a span keeps: error texts can quote input.
const maxErrorText = 200

// Fail marks span as failed with err, its message cut to maxErrorText (the attribute policy:
// no payloads in spans). A nil err does nothing.
func Fail(span trace.Span, err error) {
	if err == nil {
		return
	}
	msg := err.Error()
	if len(msg) > maxErrorText {
		msg = strings.ToValidUTF8(msg[:maxErrorText], "") + "…" // the cut may split a character
	}
	span.AddEvent("exception", trace.WithAttributes(attribute.String("exception.message", msg)))
	span.SetStatus(codes.Error, msg)
}
