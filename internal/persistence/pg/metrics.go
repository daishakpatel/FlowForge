package pg

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/multitracer"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/obs"
)

// DBMetrics are a service's Postgres signals (task 08.03: DBLatencyHigh, DBPoolExhausted):
// how long statements take and how full the pool is. One pool per service registers them.
type DBMetrics struct {
	Query prometheus.Observer // flowforge_db_query_duration_seconds
	Clock clock.Clock         // times statements; NewDBMetrics sets clock.Real
}

// NewDBMetrics registers flowforge_db_query_duration_seconds. Pass Option to NewPool to time
// the pool's statements, then Watch the pool for its size and waits.
func NewDBMetrics(reg *obs.Registry) (*DBMetrics, error) {
	h, err := reg.Histogram(prometheus.HistogramOpts{Name: "flowforge_db_query_duration_seconds",
		Help:    "Postgres statement and COPY duration as the service saw it, until its rows were closed.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}})
	if err != nil {
		return nil, err
	}
	return &DBMetrics{Query: h.WithLabelValues(), Clock: clock.Real{}}, nil
}

// Option adds the query timer to the pool's tracer, beside the tracing span (08.01).
func (m *DBMetrics) Option() PoolOption {
	return func(c *pgxpool.Config) {
		t := queryTimer{h: m.Query, c: m.Clock}
		if c.ConnConfig.Tracer == nil {
			c.ConnConfig.Tracer = t
			return
		}
		c.ConnConfig.Tracer = multitracer.New(c.ConnConfig.Tracer, t)
	}
}

// Watch exports pool's statistics, read at each scrape.
func (m *DBMetrics) Watch(reg *obs.Registry, pool *pgxpool.Pool) error {
	for _, g := range []struct {
		name, help string
		fn         func(*pgxpool.Stat) float64
	}{
		{"flowforge_db_pool_acquired_connections", "Pool connections in use.", func(s *pgxpool.Stat) float64 { return float64(s.AcquiredConns()) }},
		{"flowforge_db_pool_max_connections", "The pool's connection limit.", func(s *pgxpool.Stat) float64 { return float64(s.MaxConns()) }},
	} {
		if err := reg.GaugeFunc(prometheus.GaugeOpts{Name: g.name, Help: g.help}, func() float64 { return g.fn(pool.Stat()) }); err != nil {
			return err
		}
	}
	if err := reg.CounterFunc(prometheus.CounterOpts{Name: "flowforge_db_pool_empty_acquires_total",
		Help: "Acquires that found no idle connection and waited for one."},
		func() float64 { return float64(pool.Stat().EmptyAcquireCount()) }); err != nil {
		return err
	}
	return reg.CounterFunc(prometheus.CounterOpts{Name: "flowforge_db_pool_empty_acquire_wait_seconds_total",
		Help: "Total time acquires spent waiting for a connection."},
		func() float64 { return pool.Stat().EmptyAcquireWaitTime().Seconds() })
}

type queryStart struct{}

// queryTimer observes each statement's and each COPY's duration (pgx calls each End once per
// Start). A query ends when its rows close, so a slow reader of a large result adds to it.
// Batches are not timed: no FlowForge code sends one.
type queryTimer struct {
	h prometheus.Observer
	c clock.Clock
}

func (t queryTimer) start(ctx context.Context) context.Context {
	return context.WithValue(ctx, queryStart{}, t.c.Now())
}

func (t queryTimer) end(ctx context.Context) {
	if start, ok := ctx.Value(queryStart{}).(time.Time); ok {
		t.h.Observe(t.c.Now().Sub(start).Seconds())
	}
}

func (t queryTimer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return t.start(ctx)
}

func (t queryTimer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	t.end(ctx)
}

func (t queryTimer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromStartData) context.Context {
	return t.start(ctx)
}

func (t queryTimer) TraceCopyFromEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceCopyFromEndData) {
	t.end(ctx)
}
