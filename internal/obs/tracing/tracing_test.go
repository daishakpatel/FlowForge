package tracing

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/stats"
)

const (
	parent  = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	traceID = "0af7651916cd43dd8448eb211c80319c"
)

// recordSpans installs a provider whose spans land in the returned exporter. Tests that use it
// are not parallel: the provider is global.
func recordSpans(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return exp
}

func TestMiddleware_ContinuesTheCallersTraceAndNamesTheSpanByRoute(t *testing.T) {
	exp := recordSpans(t)
	r := chi.NewRouter()
	r.Use(Middleware)
	r.Get("/runs/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/runs/run_01SECRETID", nil)
	req.Header.Set("traceparent", parent)
	r.ServeHTTP(httptest.NewRecorder(), req)
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/nowhere", nil))

	spans := exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("%d spans, want 2", len(spans))
	}
	s := spans[0]
	if s.Name != "http./runs/{id}" || s.SpanContext.TraceID().String() != traceID {
		t.Errorf("span %q in trace %s; want http./runs/{id} in the caller's trace", s.Name, s.SpanContext.TraceID())
	}
	for _, a := range s.Attributes {
		if strings.Contains(a.Value.String(), "run_01SECRETID") {
			t.Errorf("attribute %s carries the raw path", a.Key)
		}
	}
	if spans[1].Name != "http.unmatched" {
		t.Errorf("unrouted request span = %q", spans[1].Name)
	}
}

func TestTraceparent_RoundTripsAndLinks(t *testing.T) {
	exp := recordSpans(t)
	ctx, span := Tracer().Start(WithTraceparent(context.Background(), parent), "child")
	tp := Traceparent(ctx)
	span.End()
	if !strings.HasPrefix(tp, "00-"+traceID+"-") || tp == parent {
		t.Errorf("Traceparent = %q, want the child's span in the parent's trace", tp)
	}
	if Traceparent(context.Background()) != "" {
		t.Error("a context without a span must give no traceparent")
	}
	if l, ok := Link(context.Background(), parent); !ok || l.SpanContext.TraceID().String() != traceID {
		t.Errorf("Link(context.Background(), parent) = %v, %v", l, ok)
	}
	if _, ok := Link(context.Background(), "not-a-traceparent"); ok {
		t.Error("Link accepted garbage")
	}
	if len(exp.GetSpans()) != 1 {
		t.Errorf("%d spans", len(exp.GetSpans()))
	}
}

func TestFail_KeepsABoundedMessage(t *testing.T) {
	exp := recordSpans(t)
	_, span := Tracer().Start(context.Background(), "x")
	Fail(span, nil)
	Fail(span, errors.New(strings.Repeat("payload ", 100)))
	span.End()
	s := exp.GetSpans()[0]
	if len(s.Events) != 1 || len(s.Status.Description) > maxErrorText+len("…") {
		t.Errorf("events %d, status %d bytes", len(s.Events), len(s.Status.Description))
	}
}

func TestLink_IgnoresAMalformedTraceparentInsideASpan(t *testing.T) {
	recordSpans(t)
	ctx, span := Tracer().Start(context.Background(), "tick")
	defer span.End()
	if _, ok := Link(ctx, "garbage"); ok {
		t.Error("a malformed traceparent linked to ctx's own span")
	}
}

func TestFail_CutsAtACharacterBoundary(t *testing.T) {
	exp := recordSpans(t)
	_, span := Tracer().Start(context.Background(), "x")
	Fail(span, errors.New("a"+strings.Repeat("é", 150))) // byte 200 falls inside an é
	span.End()
	if d := exp.GetSpans()[0].Status.Description; !utf8.ValidString(d) {
		t.Errorf("status is not valid UTF-8: %q", d)
	}
}

func TestMiddleware_ProbesAreNotTracedAndNoWriteIs200(t *testing.T) {
	exp := recordSpans(t)
	r := chi.NewRouter()
	r.Use(Middleware)
	ok := func(http.ResponseWriter, *http.Request) {}
	r.Get("/healthz", ok)
	r.Get("/metrics", ok)
	r.Get("/runs", ok)
	for _, p := range []string{"/healthz", "/metrics", "/runs"} {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, p, nil))
	}
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Name != "http./runs" {
		t.Fatalf("spans %v, want only http./runs", spans.Snapshots())
	}
	for _, a := range spans[0].Attributes {
		if a.Key == "http.response.status_code" && a.Value.AsInt64() != http.StatusOK {
			t.Errorf("status %d, want 200 for a handler that wrote nothing", a.Value.AsInt64())
		}
	}
}

func TestQueryName(t *testing.T) {
	for sql, want := range map[string]string{
		"-- name: ClaimQueuedTasks :many\nSELECT 1": "ClaimQueuedTasks",
		"SELECT 1":                         "query",
		"\n  -- name: GetRun :one\nSELECT": "GetRun",
	} {
		if got := queryName(sql); got != want {
			t.Errorf("queryName(%q) = %q, want %q", sql, got, want)
		}
	}
}

func TestPGTracer_SpansOnlyInsideATrace(t *testing.T) {
	exp := recordSpans(t)
	var pt PGTracer
	start := pgx.TraceQueryStartData{SQL: "-- name: GetRun :one\nSELECT"}
	pt.TraceQueryEnd(pt.TraceQueryStart(context.Background(), nil, start), nil, pgx.TraceQueryEndData{})
	if n := len(exp.GetSpans()); n != 0 {
		t.Fatalf("%d spans outside a trace, want 0", n)
	}
	ctx, span := Tracer().Start(context.Background(), "request")
	pt.TraceQueryEnd(pt.TraceQueryStart(ctx, nil, start), nil, pgx.TraceQueryEndData{Err: errors.New("boom")})
	span.End()
	if s := exp.GetSpans(); len(s) != 2 || s[0].Name != "db.GetRun" || s[0].Status.Code.String() != "Error" {
		t.Errorf("spans %v", s)
	}
}

func TestCountingExporter_CountsTheSpansOfFailedBatches(t *testing.T) {
	t.Parallel()
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: "dropped"})
	e := &countingExporter{SpanExporter: failing{}, dropped: c}
	spans := tracetest.SpanStubs{{Name: "a"}, {Name: "b"}}.Snapshots()
	if err := e.ExportSpans(context.Background(), spans); err == nil {
		t.Fatal("the error was swallowed")
	}
	if got := testutil.ToFloat64(c); got != 2 {
		t.Errorf("dropped = %v, want 2", got)
	}
}

type failing struct{ sdktrace.SpanExporter }

func (failing) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error {
	return errors.New("collector down")
}

func TestGRPC_PollingIsNotTraced(t *testing.T) {
	t.Parallel()
	for method, want := range map[string]bool{
		"/flowforge.worker.v1.WorkerService/PollTask":     false,
		"/flowforge.worker.v1.WorkerService/Heartbeat":    false,
		"/flowforge.worker.v1.WorkerService/CompleteTask": true,
		"/flowforge.worker.v1.WorkerService/ShipLogs":     true,
	} {
		if got := traced(&stats.RPCTagInfo{FullMethodName: method}); got != want {
			t.Errorf("traced(%s) = %v", method, got)
		}
	}
}
