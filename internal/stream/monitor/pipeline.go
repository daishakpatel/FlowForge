package monitor

import (
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

// Rates are per-second rates over the interval between two /stats samples.
type Rates struct {
	IntervalSeconds     float64 `json:"interval_seconds"`
	InsertedPerSecond   float64 `json:"inserted_per_second"`   // new ticks stored
	DuplicatesPerSecond float64 `json:"duplicates_per_second"` // duplicate ticks skipped
	DLQPerSecond        float64 `json:"dlq_per_second"`        // records sent to market.invalid
}

// Pipeline is the pipeline view: lag, the processor's counters, recent rates and DB-write p95.
// A part whose source is down is null.
type Pipeline struct {
	Lag               *Lag             `json:"lag"`
	Stats             *processor.Stats `json:"stats"`
	Rates             *Rates           `json:"rates"`                // null until two samples exist
	DBWriteP95Seconds *float64         `json:"db_write_p95_seconds"` // over the same interval
	FetchedAt         time.Time        `json:"fetched_at"`
}

// rates is (cur − prev) / dt; zero when a counter went down (the processor restarted).
func rates(prev, cur processor.Stats, dt time.Duration) Rates {
	r := Rates{IntervalSeconds: dt.Seconds()}
	if dt <= 0 || cur.Inserted < prev.Inserted || cur.Duplicates < prev.Duplicates || cur.DLQ < prev.DLQ {
		return r
	}
	s := dt.Seconds()
	r.InsertedPerSecond = float64(cur.Inserted-prev.Inserted) / s
	r.DuplicatesPerSecond = float64(cur.Duplicates-prev.Duplicates) / s
	r.DLQPerSecond = float64(cur.DLQ-prev.DLQ) / s
	return r
}

// p95 estimates the 95th percentile of the observations between two cumulative histograms,
// interpolating linearly inside the bucket that holds it (as Prometheus' histogram_quantile
// does). nil when nothing was observed in between, or the processor restarted.
func p95(prev, cur processor.Histogram) *float64 {
	if cur.Count <= prev.Count || len(cur.Buckets) != len(prev.Buckets) {
		return nil
	}
	for i, b := range cur.Buckets { // a bucket that shrank or grew past the total: a restart in between
		if d := int64(b.Count) - int64(prev.Buckets[i].Count); d < 0 || d > int64(cur.Count-prev.Count) { //nolint:gosec // G115: counts fit
			return nil
		}
	}
	target := 0.95 * float64(cur.Count-prev.Count)
	lower, below := 0.0, 0.0
	for i, b := range cur.Buckets {
		n := float64(b.Count) - float64(prev.Buckets[i].Count)
		if n >= target {
			v := lower + (b.UpperBound-lower)*(target-below)/max(n-below, 1e-12)
			return &v
		}
		lower, below = b.UpperBound, n
	}
	v := lower // in the +Inf bucket: the largest finite bound is the best answer
	return &v
}
