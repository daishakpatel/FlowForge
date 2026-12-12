package tracing

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// PGTracer is a pgx.QueryTracer (pgxpool.Config.ConnConfig.Tracer) that spans each query made
// inside a traced operation, named db.<sqlc query name> ("db.query" for SQL without one). It
// never starts a trace: a background loop's queries outside a span are not traced. The SQL text
// and its arguments are never recorded (the attribute policy).
type PGTracer struct{}

var _ pgx.QueryTracer = PGTracer{}

// TraceQueryStart implements pgx.QueryTracer.
func (PGTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
	name := queryName(data.SQL)
	ctx, _ = Tracer().Start(ctx, "db."+name, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system.name", "postgresql"), attribute.String("db.operation.name", name)))
	return ctx
}

// TraceQueryEnd implements pgx.QueryTracer.
func (PGTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	if data.Err != nil && !errors.Is(data.Err, pgx.ErrNoRows) {
		Fail(span, data.Err)
	}
	span.End()
}

// queryName returns the name sqlc writes in its first line ("-- name: GetRun :one"), or "query".
func queryName(sql string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(sql), "\n")
	if rest, ok := strings.CutPrefix(line, "-- name: "); ok {
		if name, _, _ := strings.Cut(rest, " "); name != "" {
			return name
		}
	}
	return "query"
}
