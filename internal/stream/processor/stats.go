package processor

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// Stats is the processor's /stats (task 05.09): its metrics' current values, cumulative since it
// started. The API's pipeline view turns two samples into rates and a recent p95.
type Stats struct {
	Inserted      int64     `json:"inserted"`       // flowforge_stream_ticks_inserted_total
	Duplicates    int64     `json:"duplicates"`     // flowforge_stream_duplicates_total
	DLQ           int64     `json:"dlq"`            // flowforge_stream_dlq_events_total, all reasons
	LateRecompute int64     `json:"late_recompute"` // flowforge_stream_late_events_total{disposition="recompute"}
	LateDLQ       int64     `json:"late_dlq"`       // flowforge_stream_late_events_total{disposition="dlq"}
	BatchFailures int64     `json:"batch_failures"` // flowforge_stream_batch_failures_total, all stages
	QueuedBatches int64     `json:"queued_batches"` // flowforge_stream_queued_batches
	Backpressure  bool      `json:"backpressure"`   // flowforge_stream_backpressure_active
	DBWrite       Histogram `json:"db_write"`       // flowforge_stream_db_write_seconds
}

// Histogram is a cumulative histogram: Buckets[i].Count observations were at most UpperBound.
type Histogram struct {
	Count   uint64   `json:"count"`
	Sum     float64  `json:"sum"`
	Buckets []Bucket `json:"buckets"`
}

// Bucket is one cumulative histogram bucket.
type Bucket struct {
	UpperBound float64 `json:"le"`
	Count      uint64  `json:"count"`
}

// Snapshot reads m's current values. Safe for concurrent use with the pipeline.
func (m *Metrics) Snapshot() (Stats, error) {
	var s Stats
	counters := []struct {
		c     prometheus.Collector
		label string // "" = every series
		value string
		to    *int64
	}{
		{m.Inserted, "", "", &s.Inserted}, {m.Duplicates, "", "", &s.Duplicates}, {m.DLQ, "", "", &s.DLQ},
		{m.Late, "disposition", lateRecompute, &s.LateRecompute}, {m.Late, "disposition", lateDLQ, &s.LateDLQ},
		{m.BatchFailures, "", "", &s.BatchFailures},
	}
	for _, c := range counters {
		for _, d := range collect(c.c) {
			if c.label == "" || hasLabel(d, c.label, c.value) {
				*c.to += int64(d.GetCounter().GetValue())
			}
		}
	}
	for _, d := range collect(m.Queued) {
		s.QueuedBatches = int64(d.GetGauge().GetValue())
	}
	for _, d := range collect(m.Backpressure) {
		s.Backpressure = d.GetGauge().GetValue() != 0
	}
	h, ok := m.DBWrite.(prometheus.Metric)
	if !ok {
		return s, fmt.Errorf("stream stats: the db write observer is not a metric (%T)", m.DBWrite)
	}
	var d dto.Metric
	if err := h.Write(&d); err != nil {
		return s, fmt.Errorf("stream stats: read db write histogram: %w", err)
	}
	s.DBWrite = Histogram{Count: d.GetHistogram().GetSampleCount(), Sum: d.GetHistogram().GetSampleSum()}
	for _, b := range d.GetHistogram().GetBucket() {
		s.DBWrite.Buckets = append(s.DBWrite.Buckets, Bucket{UpperBound: b.GetUpperBound(), Count: b.GetCumulativeCount()})
	}
	return s, nil
}

// collect returns c's series. Collect sends synchronously, so a channel large enough for every
// series of these metrics needs no reader goroutine.
func collect(c prometheus.Collector) []*dto.Metric {
	ch := make(chan prometheus.Metric, 64)
	c.Collect(ch)
	close(ch)
	var out []*dto.Metric
	for m := range ch {
		d := &dto.Metric{}
		if m.Write(d) == nil {
			out = append(out, d)
		}
	}
	return out
}

func hasLabel(d *dto.Metric, name, value string) bool {
	for _, l := range d.GetLabel() {
		if l.GetName() == name {
			return l.GetValue() == value
		}
	}
	return false
}
