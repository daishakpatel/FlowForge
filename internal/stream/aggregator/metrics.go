package aggregator

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/obs"
)

// Metrics are the aggregator's 00E §11.1 metrics.
type Metrics struct {
	Marked     prometheus.Counter     // flowforge_stream_windows_marked_total
	Written    *prometheus.CounterVec // flowforge_stream_aggregates_total{result}: open, final, unchanged, error
	Published  *prometheus.CounterVec // flowforge_stream_aggregate_events_total{result}: ok, error
	Cycles     *prometheus.CounterVec // flowforge_stream_aggregator_cycles_total{result}: ok, error
	DirtySize  prometheus.Gauge       // flowforge_stream_dirty_windows
	Recompute  prometheus.Observer    // flowforge_stream_recompute_seconds, per window
	CascadeOut prometheus.Counter     // flowforge_stream_cascade_windows_total
}

// NewMetrics registers the aggregator metrics on reg.
func NewMetrics(reg *obs.Registry) (*Metrics, error) {
	vec := func(name, help, label string, values ...string) (*prometheus.CounterVec, error) {
		var labels []string
		if label != "" {
			labels = []string{label}
		}
		v, err := reg.Counter(prometheus.CounterOpts{Name: name, Help: help}, labels...)
		if err != nil {
			return nil, fmt.Errorf("aggregator metrics: %w", err)
		}
		for _, x := range values {
			v.WithLabelValues(x) // export zeros
		}
		return v, nil
	}
	marked, err := vec("flowforge_stream_windows_marked_total", "Windows added to the dirty set (or marked again).", "")
	if err != nil {
		return nil, err
	}
	written, err := vec("flowforge_stream_aggregates_total", "Window recomputes, by result: open or final (written), unchanged (no write), error (retried next cycle).", "result", "open", "final", "unchanged", "error")
	if err != nil {
		return nil, err
	}
	published, err := vec("flowforge_stream_aggregate_events_total", "market.aggregates events, by result: ok or error (lost; best effort).", "result", "ok", "error")
	if err != nil {
		return nil, err
	}
	cycles, err := vec("flowforge_stream_aggregator_cycles_total", "Aggregator cycles, by result: ok or error.", "result", "ok", "error")
	if err != nil {
		return nil, err
	}
	cascade, err := vec("flowforge_stream_cascade_windows_total", "Later windows marked dirty because a final close they read changed.", "")
	if err != nil {
		return nil, err
	}
	dirty, err := reg.Gauge(prometheus.GaugeOpts{Name: "flowforge_stream_dirty_windows", Help: "Windows waiting in the dirty set, as of the last cycle."})
	if err != nil {
		return nil, fmt.Errorf("aggregator metrics: %w", err)
	}
	rec, err := reg.Histogram(prometheus.HistogramOpts{
		Name: "flowforge_stream_recompute_seconds", Help: "Time to recompute and upsert one window.",
		Buckets: []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, 1},
	})
	if err != nil {
		return nil, fmt.Errorf("aggregator metrics: %w", err)
	}
	return &Metrics{
		Marked: marked.WithLabelValues(), Written: written, Published: published, Cycles: cycles,
		DirtySize: dirty.WithLabelValues(), Recompute: rec.WithLabelValues(), CascadeOut: cascade.WithLabelValues(),
	}, nil
}
