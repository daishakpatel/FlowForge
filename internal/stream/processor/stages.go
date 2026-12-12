package processor

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/obs/tracing"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// unit is one partition's records from one poll, in offset order: the batch the stages pass on.
type unit struct {
	tk   ticket
	recs []*kgo.Record
	now  time.Time // the decode time: the domain checks' "now"
	dec  []decoded // one per record, filled by the decode stage
}

type decoded struct {
	tick   domain.Tick
	reason domain.Reason
	detail string
}

// Run consumes cons until ctx ends, then drains (shutdown.go) and returns: nil after a clean
// drain and final commit, ErrDrainTimeout when FF_SHUTDOWN_TIMEOUT cut the drain short, or the
// error of a bug that stopped the pipeline. Stages, each joined to the next by bounded queues:
//
//	fetch (this goroutine) → decode (DecodeWorkers) → persist (PersistWorkers) → ack tracker → commit
//
// Each partition is pinned to one decode and one persist worker, so its batches stay in offset
// order (the lateness policy needs that); different partitions run in parallel.
func (p *Pipeline) Run(ctx context.Context, cons Consumer) error {
	p.commitMu.Lock()
	p.cons = cons
	p.lastCommit = p.Clock.Now() // the first periodic commit comes one interval in
	p.commitMu.Unlock()
	// work outlives ctx: the stages keep going while they drain, until the drain's deadline.
	work, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	fetchCtx, stopFetch := context.WithCancel(ctx)
	defer stopFetch()

	decodeQ, persistQ := queues(p.cfg.DecodeWorkers, p.cfg.QueueDepth), queues(p.cfg.PersistWorkers, p.cfg.QueueDepth)
	var decoders, persisters sync.WaitGroup
	for _, q := range decodeQ {
		decoders.Go(func() { p.decode(work, q, persistQ) })
	}
	for _, q := range persistQ {
		persisters.Go(func() { p.persist(work, q, stopFetch) })
	}
	p.fetch(fetchCtx, cons, decodeQ, persistQ)
	return p.shutdown(ctx, cancelWork, decodeQ, persistQ, &decoders, &persisters)
}

func queues(n, depth int) []chan *unit {
	qs := make([]chan *unit, n)
	for i := range qs {
		qs[i] = make(chan *unit, depth)
	}
	return qs
}

func pick(qs []chan *unit, partition int32) chan *unit { return qs[int(partition)%len(qs)] }

// fetch polls until ctx ends, applying backpressure before each poll and handing each
// partition's records to its decode worker. A full queue blocks it: memory stays bounded even
// before the pause takes effect.
func (p *Pipeline) fetch(ctx context.Context, cons Consumer, decodeQ, persistQ []chan *unit) {
	failures := 0
	for ctx.Err() == nil {
		p.applyPressure(cons, decodeQ, persistQ)
		p.maybeCommit(ctx)
		pctx, cancel := context.WithTimeout(ctx, p.cfg.BatchMaxWait)
		recs, err := cons.Poll(pctx, p.cfg.BatchSize)
		cancel()
		switch {
		case errors.Is(err, kafka.ErrClosed):
			p.fail(err)
			return
		case err != nil:
			p.Logger.WarnContext(ctx, "stream: poll failed", "err", err, "records", len(recs))
			if len(recs) == 0 { // an error returned at once would otherwise spin
				p.Metrics.BatchFailures.WithLabelValues(stagePoll).Inc()
				if p.Clock.Sleep(ctx, backoff(failures)) != nil {
					return
				}
				failures++
				continue
			}
		}
		failures = 0
		units := p.split(recs)
		for i, u := range units {
			q := pick(decodeQ, u.tk.partition)
			select {
			case q <- u:
				continue
			default: // the queue is full: pause before blocking, so the stall shows and the client stops fetching
				p.applyPressure(cons, decodeQ, persistQ)
			}
			select {
			case q <- u:
			case <-ctx.Done():
				for _, rest := range units[i:] {
					p.acks.abandon(rest.tk) // not handed on: commits stop before it, so it is read again
				}
				return
			}
		}
	}
}

// split groups recs by partition, keeping offset order, and registers each group with the ack
// tracker. Records of a partition being revoked are dropped: its next owner reads them.
func (p *Pipeline) split(recs []*kgo.Record) []*unit {
	var units []*unit
	byPart := map[int32]*unit{}
	for _, r := range recs {
		u := byPart[r.Partition]
		if u == nil {
			u = &unit{}
			byPart[r.Partition] = u
			units = append(units, u)
		}
		u.recs = append(u.recs, r)
	}
	kept := units[:0]
	for _, u := range units {
		tk, ok := p.acks.begin(u.recs[0].Partition, u.recs[len(u.recs)-1].Offset)
		if !ok {
			continue
		}
		u.tk = tk
		kept = append(kept, u)
	}
	return kept
}

// decode decodes each unit's records and hands the unit to its partition's persist worker. After
// the drain deadline it only abandons what is left.
func (p *Pipeline) decode(work context.Context, in <-chan *unit, persistQ []chan *unit) {
	for u := range in {
		if work.Err() != nil {
			p.acks.abandon(u.tk)
			continue
		}
		u.now = p.Clock.Now()
		u.dec = make([]decoded, len(u.recs))
		for i, r := range u.recs {
			at := u.now
			if p.cfg.Replay && !r.Timestamp.IsZero() {
				at = r.Timestamp // judged as when it was produced (the live decision, if live kept up)
			}
			t, reason, detail := Decode(p.Registry, r.Value, at)
			u.dec[i] = decoded{tick: t, reason: reason, detail: detail}
		}
		select {
		case pick(persistQ, u.tk.partition) <- u:
		case <-work.Done():
			p.acks.abandon(u.tk)
		}
	}
}

// persist makes each unit durable (handle), then marks it done for the ack tracker and commits
// when the interval allows. A bug stops the pipeline (stopFetch); its unit and the ones after it
// are abandoned, so nothing past them is committed.
func (p *Pipeline) persist(work context.Context, in <-chan *unit, stopFetch context.CancelFunc) {
	for u := range in {
		if work.Err() != nil || p.failed() {
			p.acks.abandon(u.tk)
			continue
		}
		ctx, span := batchSpan(work, u)
		err := p.handle(ctx, u)
		if span != nil {
			tracing.Fail(span, err)
			span.End()
		}
		if err != nil {
			p.acks.abandon(u.tk)
			if work.Err() == nil {
				p.fail(err)
				stopFetch()
			}
			continue
		}
		p.acks.done(u.tk)
		p.maybeCommit(work)
	}
}

// batchSpan starts a processor.batch span for u when its records carry a traceparent (08.01):
// the first one is the parent and the others are links. Untraced records make no span, and
// there is never one per tick.
func batchSpan(ctx context.Context, u *unit) (context.Context, trace.Span) {
	parent := ""
	var links []trace.Link
	for _, r := range u.recs {
		tp, _ := kafka.Header(r, kafka.HeaderTraceparent)
		l, valid := tracing.Link(ctx, tp) // a missing or malformed header is skipped
		switch {
		case !valid || tp == parent:
		case parent == "":
			parent = tp
		case len(links) < maxBatchLinks:
			links = append(links, l)
		}
	}
	if parent == "" {
		return ctx, nil
	}
	return tracing.Tracer().Start(tracing.WithTraceparent(ctx, parent), "processor.batch", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(links...), trace.WithAttributes(attribute.Int("messaging.batch.message_count", len(u.recs)),
			attribute.Int("messaging.destination.partition.id", int(u.tk.partition))))
}

// maxBatchLinks caps a batch span's links; a unit holds up to a fetch's records.
const maxBatchLinks = 32

func (p *Pipeline) fail(err error) {
	p.fatalMu.Lock()
	defer p.fatalMu.Unlock()
	if p.fatal == nil {
		p.fatal = err
		p.Logger.Error("stream: pipeline stopped", "err", err)
	}
}

func (p *Pipeline) failed() bool {
	p.fatalMu.Lock()
	defer p.fatalMu.Unlock()
	return p.fatal != nil
}
