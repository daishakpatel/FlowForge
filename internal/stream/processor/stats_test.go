package processor_test

import (
	"testing"

	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

// TestMetrics_SnapshotReportsWhatWasCounted (05.09): /stats is a snapshot of the processor's own
// metrics: cumulative counters, the queue gauge, backpressure and the DB-write histogram.
func TestMetrics_SnapshotReportsWhatWasCounted(t *testing.T) {
	t.Parallel()
	m, err := processor.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	m.Inserted.Add(100)
	m.Duplicates.Add(7)
	m.DLQ.WithLabelValues("bad_json").Add(2)
	m.DLQ.WithLabelValues("too_late").Add(3)
	m.Late.WithLabelValues("recompute").Add(4)
	m.Late.WithLabelValues("dlq").Add(3)
	m.Queued.Set(5)
	m.Backpressure.Set(1)
	m.DBWrite.Observe(0.003)
	m.DBWrite.Observe(0.2)
	s, err := m.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if s.Inserted != 100 || s.Duplicates != 7 || s.DLQ != 5 || s.LateRecompute != 4 || s.LateDLQ != 3 ||
		s.QueuedBatches != 5 || !s.Backpressure || s.DBWrite.Count != 2 {
		t.Fatalf("snapshot %+v", s)
	}
	var below5ms, below250ms uint64
	for _, b := range s.DBWrite.Buckets {
		switch b.UpperBound {
		case 0.005:
			below5ms = b.Count
		case 0.25:
			below250ms = b.Count
		}
	}
	if below5ms != 1 || below250ms != 2 {
		t.Errorf("buckets %+v; want 1 write under 5 ms and 2 under 250 ms (cumulative)", s.DBWrite.Buckets)
	}
}
