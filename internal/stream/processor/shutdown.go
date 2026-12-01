package processor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrDrainTimeout is Run's result when FF_SHUTDOWN_TIMEOUT ended the drain before every
// in-flight batch was durable. What was durable is committed; the rest is read again later.
var ErrDrainTimeout = errors.New("stream: shutdown timed out before the pipeline drained")

// finalCommitTimeout bounds the last, synchronous commit after the drain.
const finalCommitTimeout = 10 * time.Second

// dbUnhealthyAfter is how long TimescaleDB writes may keep failing before /readyz reports the
// pipeline unready (master spec §6.2: "TimescaleDB slow/down").
const dbUnhealthyAfter = 10 * time.Second

// shutdown drains the stages once the fetch has stopped (the graceful shutdown, FR-KAFKA-12):
// close the decode queues, let every queued batch become durable within ShutdownTimeout (then
// cancel the rest), and commit synchronously what is durable. The caller then closes the
// consumer, which leaves the group.
func (p *Pipeline) shutdown(ctx context.Context, cancelWork context.CancelFunc, decodeQ, persistQ []chan *unit, decoders, persisters *sync.WaitGroup) error {
	for _, q := range decodeQ {
		close(q)
	}
	drained := make(chan struct{})
	go func() {
		decoders.Wait()
		for _, q := range persistQ {
			close(q)
		}
		persisters.Wait()
		close(drained)
	}()
	timer := p.Clock.NewTimer(p.cfg.ShutdownTimeout)
	defer timer.Stop()
	timedOut := false
	select {
	case <-drained:
	case <-timer.C():
		timedOut = true
		cancelWork()
		<-drained
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalCommitTimeout)
	defer cancel()
	p.commitMu.Lock()
	cerr := p.commitLocked(cctx, nil)
	p.commitMu.Unlock()
	p.fatalMu.Lock()
	fatal := p.fatal
	p.fatalMu.Unlock()
	switch {
	case fatal != nil:
		return fatal
	case timedOut:
		return ErrDrainTimeout
	case cerr != nil:
		return fmt.Errorf("final commit: %w", cerr)
	}
	return nil
}

// Ready reports whether the pipeline can make progress, for /readyz: an error once TimescaleDB
// writes have kept failing for dbUnhealthyAfter. Consumption is already paused then, by
// backpressure, since the persist stage holds its batches.
func (p *Pipeline) Ready(context.Context) error {
	since := p.dbFailingSince.Load()
	if since == 0 {
		return nil
	}
	if d := p.Clock.Now().Sub(time.Unix(0, since)); d >= dbUnhealthyAfter {
		return fmt.Errorf("timescale writes failing for %s", d.Round(time.Second))
	}
	return nil
}
