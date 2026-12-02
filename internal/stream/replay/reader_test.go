package replay

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
)

// fakeFetcher hands out its polls in order, then blocks until ctx ends.
type fakeFetcher struct {
	mu     sync.Mutex
	polls  [][]*kgo.Record
	maxes  []int // maxRecords of each Poll
	paused []int32
}

func (f *fakeFetcher) Poll(ctx context.Context, maxRecords int) ([]*kgo.Record, error) {
	f.mu.Lock()
	f.maxes = append(f.maxes, maxRecords)
	if len(f.polls) > 0 {
		p := f.polls[0]
		f.polls = f.polls[1:]
		f.mu.Unlock()
		return p, nil
	}
	f.mu.Unlock()
	<-ctx.Done()
	return nil, nil
}

func (f *fakeFetcher) PauseFetch()  {}
func (f *fakeFetcher) ResumeFetch() {}
func (f *fakeFetcher) PausePartitions(ps ...int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paused = append(f.paused, ps...)
}

func recs(partition int32, from, to int64) []*kgo.Record {
	var out []*kgo.Record
	for o := from; o < to; o++ {
		out = append(out, &kgo.Record{Partition: partition, Offset: o})
	}
	return out
}

// TestReader_StopsAtTheEndCapturedAtStart: records at or past a partition's end are dropped
// (the topic keeps growing) and the partition is paused once its last record in range is read.
func TestReader_StopsAtTheEndCapturedAtStart(t *testing.T) {
	t.Parallel()
	f := &fakeFetcher{polls: [][]*kgo.Record{append(recs(0, 0, 3), recs(1, 7, 12)...)}}
	r := newReader(f, map[int32]Range{0: {0, 5}, 1: {7, 9}}, clock.NewFake(t0), 1000, nopSave)
	got, err := r.Poll(t.Context(), 500)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 || r.Read() != 5 {
		t.Fatalf("Poll kept %d records (read %d); want 3 of partition 0 and 2 of partition 1", len(got), r.Read())
	}
	for _, rec := range got {
		if rec.Partition == 1 && rec.Offset >= 9 {
			t.Errorf("kept partition 1 offset %d past the end 9", rec.Offset)
		}
	}
	if len(f.paused) == 0 || f.paused[0] != 1 {
		t.Errorf("paused %v; want partition 1 (read to its end) and not 0", f.paused)
	}
}

// TestReader_DoneOnceEveryPartitionIsCommittedToItsEnd: Done closes when the commits (the
// pipeline's durable prefix) reach every partition's end, not before; each commit is saved first.
func TestReader_DoneOnceEveryPartitionIsCommittedToItsEnd(t *testing.T) {
	t.Parallel()
	var saved []map[int32]int64
	save := func(_ context.Context, next map[int32]int64) error {
		saved = append(saved, maps.Clone(next))
		return nil
	}
	r := newReader(&fakeFetcher{}, map[int32]Range{0: {0, 5}, 1: {7, 9}}, clock.NewFake(t0), 1000, save)
	steps := []struct {
		commit map[int32]int64
		done   bool
	}{
		{map[int32]int64{0: 5}, false},
		{map[int32]int64{1: 8}, false},
		{map[int32]int64{1: 9}, true},
	}
	for i, s := range steps {
		if err := r.CommitOffsets(t.Context(), s.commit); err != nil {
			t.Fatal(err)
		}
		select {
		case <-r.Done():
			if !s.done {
				t.Fatalf("step %d: done before every partition reached its end", i)
			}
		default:
			if s.done {
				t.Fatalf("step %d: not done", i)
			}
		}
	}
	if want := (map[int32]int64{0: 5, 1: 9}); !maps.Equal(saved[len(saved)-1], want) {
		t.Errorf("last saved progress %v; want %v (all partitions, merged)", saved[len(saved)-1], want)
	}
}

// TestReader_FailedSaveIsNotProgress: a commit the store did not take is returned to the pipeline
// (which retries it) and does not count toward done.
func TestReader_FailedSaveIsNotProgress(t *testing.T) {
	t.Parallel()
	boom := errors.New("db down")
	r := newReader(&fakeFetcher{}, map[int32]Range{0: {0, 1}}, clock.NewFake(t0), 1000,
		func(context.Context, map[int32]int64) error { return boom })
	if err := r.CommitOffsets(t.Context(), map[int32]int64{0: 1}); !errors.Is(err, boom) {
		t.Fatalf("CommitOffsets = %v, want the save error", err)
	}
	select {
	case <-r.Done():
		t.Fatal("done after a failed save")
	default:
	}
}

// TestReader_PacesToMaxEventsPerSecond (FF_REPLAY_MAX_EVENTS_PER_SEC): a poll asks for at most a
// second's worth of records, and after reading n records the next poll waits n/rate.
func TestReader_PacesToMaxEventsPerSecond(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(t0)
	f := &fakeFetcher{polls: [][]*kgo.Record{recs(0, 0, 10), recs(0, 10, 15)}}
	r := newReader(f, map[int32]Range{0: {0, 100}}, clk, 10, nopSave)
	if got, _ := r.Poll(t.Context(), 500); len(got) != 10 {
		t.Fatalf("first poll: %d records", len(got))
	}
	polled := make(chan int, 1)
	go func() {
		got, _ := r.Poll(t.Context(), 500)
		polled <- len(got)
	}()
	clk.BlockUntilWaiters(1) // the second poll waits for the budget
	clk.Advance(999 * time.Millisecond)
	if clk.Waiters() != 1 {
		t.Fatal("second poll stopped waiting before a second had passed")
	}
	clk.Advance(time.Millisecond)
	if n := <-polled; n != 5 {
		t.Fatalf("second poll: %d records", n)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.maxes[0] != 10 {
		t.Errorf("asked for %d records; want at most the rate, 10", f.maxes[0])
	}
}

func nopSave(context.Context, map[int32]int64) error { return nil }
