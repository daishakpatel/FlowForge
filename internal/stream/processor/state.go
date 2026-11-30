package processor

import (
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// watermarks is one batch's view of the partitions' stored state, the input of the lateness
// policy (FR-KAFKA-09). It is read from the Store before every batch, not kept in memory: another
// group member may have advanced a partition this one was just assigned, and a crash may have
// left a stored batch uncommitted. Ticks of a batch see the event times of the ticks before them.
type watermarks struct {
	latest  map[int32]time.Time
	durable map[int32]int64 // offsets at or below this were stored by an earlier batch attempt
}

func newWatermarks(states map[int32]PartitionState) watermarks {
	w := watermarks{latest: map[int32]time.Time{}, durable: map[int32]int64{}}
	for p, s := range states {
		w.latest[p], w.durable[p] = s.MaxEventTime, s.LastOffset
	}
	return w
}

// classify decides a tick's fate on its partition: by its one-minute window's end against the
// partition's watermark (latest event time - allowed lateness).
func (w watermarks) classify(partition int32, t domain.Tick, allowed, maxLateness time.Duration) domain.Lateness {
	latest := w.latest[partition]
	if latest.IsZero() {
		return domain.OnTime // the partition's first tick sets its watermark
	}
	win, _ := domain.WindowFor(t.EventTime, domain.Window1m) // 1m is a valid size
	return domain.Classify(win.End(), domain.Watermark(latest, allowed), maxLateness)
}

// redelivered reports whether offset was already stored (with its DLQ records published) by an
// earlier attempt whose commit was lost. Its tick was classified against an older watermark then,
// so it must not be judged too late now against a watermark it helped advance.
func (w watermarks) redelivered(partition int32, offset int64) bool {
	d, ok := w.durable[partition]
	return ok && offset <= d
}

func (w watermarks) observe(partition int32, at time.Time) {
	if at.After(w.latest[partition]) {
		w.latest[partition] = at
	}
}
