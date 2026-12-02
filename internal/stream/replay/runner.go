package replay

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

// errStopped is a progress save's answer once the job is no longer running (cancelled).
var errStopped = errors.New("replay job is no longer running")

// outcome is how an execution ended: done (the whole range durable), cancelled (by Cancel), or
// neither, with the pipeline's error.
type outcome struct {
	done, cancelled bool
	counters        counters
	err             error
}

// countingStore counts the ticks of each durable batch: written (stored or found stored) and
// inserted (new).
type countingStore struct {
	processor.Store
	written, inserted atomic.Int64
}

func (c *countingStore) Persist(ctx context.Context, rows []processor.Row, states []processor.PartitionState) (int64, error) {
	n, err := c.Store.Persist(ctx, rows, states)
	if err == nil {
		c.written.Add(int64(len(rows)))
		c.inserted.Add(n)
	}
	return n, err
}

// suppressedDLQ is a replay's DLQ: the records the live run already sent to market.invalid are
// counted, not sent again (task 05.07 decision).
type suppressedDLQ struct{ n atomic.Int64 }

func (d *suppressedDLQ) Produce(_ context.Context, recs ...*kgo.Record) error {
	d.n.Add(int64(len(recs)))
	return nil
}

// execute runs spec's ranges through the processor's stages on the replay's own group, with an
// aggregator recomputing the windows they mark dirty, until the range is durable, the job is
// cancelled or ctx ends; then it drains and recomputes the touched windows.
func (s *Service) execute(ctx context.Context, spec Spec, ranges map[int32]Range) outcome {
	starts := make(map[int32]int64, len(ranges))
	for p, r := range ranges {
		starts[p] = r.Start
	}
	src, err := kafka.NewPartitionReader(s.d.Kafka, s.cfg.Topic, starts)
	if err != nil {
		return outcome{err: err}
	}
	defer src.Close()
	ticks := &countingStore{Store: processor.NewPGStore(s.d.Pool, spec.Group(), s.cfg.Topic, s.d.Clock.Now)}
	dlq := &suppressedDLQ{}
	agg, p, err := s.stages(spec, ticks, dlq)
	if err != nil {
		return outcome{err: err}
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	var cancelled atomic.Bool
	var r *reader
	snapshot := func(next map[int32]int64) counters {
		c := counters{read: r.Read(), written: ticks.written.Load(), progress: Progress{
			Partitions: map[int32]PartitionProgress{}, Inserted: ticks.inserted.Load(), DLQSuppressed: dlq.n.Load()}}
		for part, rg := range ranges {
			c.progress.Partitions[part] = PartitionProgress{Start: rg.Start, End: rg.End, Next: max(next[part], rg.Start)}
		}
		return c
	}
	r = newReader(src, ranges, s.d.Clock, s.cfg.MaxEventsPerSec, func(cctx context.Context, next map[int32]int64) error {
		ok, err := s.store.saveProgress(cctx, spec.ID, snapshot(next))
		if err == nil && !ok {
			cancelled.Store(true)
			stop()
			return errStopped
		}
		return err
	})
	aggCtx, stopAgg := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { _ = agg.Run(aggCtx) }) // returns nil when aggCtx ends
	wg.Go(func() { s.watch(runCtx, spec.ID, r.Done(), &cancelled, stop) })
	runErr := p.Run(runCtx, r)
	stop()
	stopAgg()
	wg.Wait()
	s.settle(ctx, agg)
	if err := s.store.q.DeleteIngestStateOfGroup(context.WithoutCancel(ctx), spec.Group()); err != nil {
		s.d.Logger.WarnContext(ctx, "replay: could not delete its watermark rows; they are unused", "group", spec.Group(), "err", err)
	}
	o := outcome{counters: snapshot(r.Committed())}
	select {
	case <-r.Done():
		o.done = true
	default:
		o.cancelled, o.err = cancelled.Load(), runErr
	}
	return o
}

// stages builds the job's aggregator and pipeline: the live code with the replay flag, the
// spec's filter, the replay's own group (fresh watermarks) and private metrics.
func (s *Service) stages(spec Spec, ticks processor.Store, dlq processor.Publisher) (*aggregator.Aggregator, *processor.Pipeline, error) {
	am, err := aggregator.NewMetrics(obs.NewRegistry())
	if err != nil {
		return nil, nil, err
	}
	pm, err := processor.NewMetrics(obs.NewRegistry())
	if err != nil {
		return nil, nil, err
	}
	agg := aggregator.New(s.cfg.Aggregator, aggregator.Deps{Store: aggregator.NewPGStore(s.d.Pool), Publisher: s.d.Publisher,
		Registry: s.d.Registry, Clock: s.d.Clock, Metrics: am, Logger: s.d.Logger})
	cfg := s.cfg.Pipeline
	cfg.Group, cfg.Topic, cfg.InvalidTopic = spec.Group(), s.cfg.Topic, s.cfg.InvalidTopic
	cfg.Replay, cfg.Keep, cfg.BacklogMax = true, spec.keep(), s.cfg.Aggregator.MaxDirty
	p := processor.New(cfg, processor.Deps{DLQ: dlq, Store: ticks, Sink: agg, Backlog: agg.Backlog,
		Registry: s.d.Registry, Clock: s.d.Clock, Metrics: pm, Logger: s.d.Logger})
	return agg, p, nil
}

// watch stops the run when its range is done or the job is cancelled (checked every StatusPoll),
// until ctx ends.
func (s *Service) watch(ctx context.Context, id string, done <-chan struct{}, cancelled *atomic.Bool, stop context.CancelFunc) {
	t := s.d.Clock.NewTicker(s.cfg.StatusPoll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			stop()
			return
		case <-t.C():
			if j, err := s.store.get(ctx, id); err == nil && j.Status == StatusCancelled {
				cancelled.Store(true)
				stop()
				return
			}
		}
	}
}

// settle recomputes the dirty windows (the replay's and any others) until a cycle writes nothing,
// within the shutdown timeout. What it does not reach stays marked for the live aggregator: the
// dirty set is durable (05.05).
func (s *Service) settle(ctx context.Context, agg *aggregator.Aggregator) {
	timeout := s.cfg.Pipeline.ShutdownTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	for sctx.Err() == nil {
		res, err := agg.Cycle(sctx)
		if err != nil {
			s.d.Logger.WarnContext(ctx, "replay: final recompute cut short; the live aggregator finishes it", "err", err)
			return
		}
		if !res.More && res.Written == 0 {
			return
		}
	}
}
