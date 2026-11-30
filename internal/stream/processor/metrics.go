package processor

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// The disposition label values of flowforge_stream_late_events_total, and the stage label values
// of flowforge_stream_batch_failures_total.
const (
	lateRecompute = "recompute" // stored with late=true; its window is recomputed (05.05)
	lateDLQ       = "dlq"       // beyond max lateness: sent to market.invalid as too_late

	stageDLQ  = "dlq"
	stageDB   = "db"
	stageSink = "sink"
	stagePoll = "poll"
)

// dlqReasons are every reason the processor sends to market.invalid.
var dlqReasons = []domain.Reason{
	ReasonTooLarge, ReasonBadJSON, ReasonSchemaInvalid, ReasonUnknownEventType, ReasonUnknownVersion,
	domain.ReasonMissingField, domain.ReasonBadSymbol, domain.ReasonNonpositivePrice, domain.ReasonNegativeVolume,
	domain.ReasonFutureTimestamp, domain.ReasonTooOld, domain.ReasonTooLate,
}

// Metrics are the processor's 00E §11.1 metrics.
type Metrics struct {
	Inserted      prometheus.Counter     // flowforge_stream_ticks_inserted_total
	Duplicates    prometheus.Counter     // flowforge_stream_duplicates_total
	DLQ           *prometheus.CounterVec // flowforge_stream_dlq_events_total{reason}
	Late          *prometheus.CounterVec // flowforge_stream_late_events_total{disposition}
	BatchFailures *prometheus.CounterVec // flowforge_stream_batch_failures_total{stage}
	DBWrite       prometheus.Observer    // flowforge_stream_db_write_seconds
}

func reasonValues() []string {
	out := make([]string, len(dlqReasons))
	for i, r := range dlqReasons {
		out[i] = string(r)
	}
	return out
}

// NewMetrics registers the processor metrics on reg.
func NewMetrics(reg *obs.Registry) (*Metrics, error) {
	counters := []struct {
		name, help   string
		label        string
		zeroedValues []string // exported as zeros, so rate queries see the series from the start
	}{
		{"flowforge_stream_ticks_inserted_total", "Ticks stored for the first time.", "", nil},
		{"flowforge_stream_duplicates_total", "Ticks already stored (same event_id and event_time), skipped.", "", nil},
		{"flowforge_stream_dlq_events_total", "Records sent to market.invalid, by reason.", "reason",
			reasonValues()},
		{"flowforge_stream_late_events_total", "Late ticks, by disposition: recompute (stored, window recomputed) or dlq (too late).", "disposition",
			[]string{lateRecompute, lateDLQ}},
		{"flowforge_stream_batch_failures_total", "Batch attempts that failed and were retried, by stage: poll, dlq, db, sink.", "stage",
			[]string{stagePoll, stageDLQ, stageDB, stageSink}},
	}
	vecs := make([]*prometheus.CounterVec, len(counters))
	for i, c := range counters {
		var labels []string
		if c.label != "" {
			labels = []string{c.label}
		}
		v, err := reg.Counter(prometheus.CounterOpts{Name: c.name, Help: c.help}, labels...)
		if err != nil {
			return nil, fmt.Errorf("stream metrics: %w", err)
		}
		for _, z := range c.zeroedValues {
			v.WithLabelValues(z)
		}
		vecs[i] = v
	}
	h, err := reg.Histogram(prometheus.HistogramOpts{
		Name: "flowforge_stream_db_write_seconds", Help: "Time to store one batch (ticks and ingest state, one transaction).",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	})
	if err != nil {
		return nil, fmt.Errorf("stream metrics: %w", err)
	}
	return &Metrics{
		Inserted: vecs[0].WithLabelValues(), Duplicates: vecs[1].WithLabelValues(),
		DLQ: vecs[2], Late: vecs[3], BatchFailures: vecs[4], DBWrite: h.WithLabelValues(),
	}, nil
}
