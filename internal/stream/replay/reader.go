package replay

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
)

// fetcher is the part of a kafka.NewPartitionReader consumer the reader uses.
type fetcher interface {
	Poll(ctx context.Context, maxRecords int) ([]*kgo.Record, error)
	PauseFetch()
	ResumeFetch()
	PausePartitions(partitions ...int32)
}

// reader is a replay's processor.Consumer: it hands the pipeline only the records inside the
// job's ranges, paced to perSec records a second, and turns the pipeline's commits (the durable
// prefix of each partition, from its ack tracker) into saved job progress instead of Kafka
// offsets: the replay never commits to any consumer group. Done closes once every partition's
// saved progress reaches its end.
//
// Poll runs on the pipeline's fetch goroutine only; CommitOffsets may run on any goroutine (the
// pipeline serializes commits).
type reader struct {
	src    fetcher
	ranges map[int32]Range
	clk    clock.Clock
	perSec int
	save   func(ctx context.Context, next map[int32]int64) error

	nextPoll time.Time    // pacing: no poll before this (fetch goroutine only)
	read     atomic.Int64 // records handed to the pipeline

	mu        sync.Mutex
	committed map[int32]int64 // saved next offsets (under mu)
	done      chan struct{}
	doneOnce  sync.Once
}

func newReader(src fetcher, ranges map[int32]Range, clk clock.Clock, perSec int, save func(context.Context, map[int32]int64) error) *reader {
	return &reader{src: src, ranges: ranges, clk: clk, perSec: max(perSec, 1), save: save, committed: map[int32]int64{}, done: make(chan struct{})}
}

// Poll waits for the rate budget, then returns the fetched records that are in range. A
// partition is paused once its last record in range is read, so a growing topic is not fetched
// past the end.
func (r *reader) Poll(ctx context.Context, maxRecords int) ([]*kgo.Record, error) {
	if wait := r.nextPoll.Sub(r.clk.Now()); wait > 0 {
		if r.clk.Sleep(ctx, wait) != nil {
			return nil, nil // ctx ended: not an error (like kafka.Consumer.Poll)
		}
	}
	if maxRecords <= 0 || maxRecords > r.perSec {
		maxRecords = r.perSec // one poll takes at most a second's budget
	}
	recs, err := r.src.Poll(ctx, maxRecords)
	kept := recs[:0]
	for _, rec := range recs {
		rg, ok := r.ranges[rec.Partition]
		if !ok {
			continue
		}
		if rec.Offset >= rg.End-1 {
			r.src.PausePartitions(rec.Partition)
		}
		if rec.Offset < rg.End {
			kept = append(kept, rec)
		}
	}
	r.read.Add(int64(len(kept)))
	r.nextPoll = later(r.nextPoll, r.clk.Now()).Add(time.Duration(len(kept)) * time.Second / time.Duration(r.perSec))
	return kept, err
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// CommitOffsets saves next (merged with earlier commits) as the job's progress; once it is saved
// and every partition has reached its end, Done closes. A failed save is returned, and the
// pipeline retries with its next commit.
func (r *reader) CommitOffsets(ctx context.Context, next map[int32]int64) error {
	r.mu.Lock()
	merged := maps.Clone(r.committed)
	r.mu.Unlock()
	maps.Copy(merged, next)
	if err := r.save(ctx, merged); err != nil {
		return err
	}
	r.mu.Lock()
	r.committed = merged
	r.mu.Unlock()
	for p, rg := range r.ranges {
		if merged[p] < rg.End {
			return nil
		}
	}
	r.doneOnce.Do(func() { close(r.done) })
	return nil
}

// PauseFetch and ResumeFetch are the pipeline's backpressure.
func (r *reader) PauseFetch()  { r.src.PauseFetch() }
func (r *reader) ResumeFetch() { r.src.ResumeFetch() }

// Done closes when the whole range is durable and saved.
func (r *reader) Done() <-chan struct{} { return r.done }

// Read returns how many records in range were handed to the pipeline.
func (r *reader) Read() int64 { return r.read.Load() }

// Committed returns the saved next offset of each partition.
func (r *reader) Committed() map[int32]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.committed)
}
