package processor

import (
	"context"
	"slices"
)

// Assigned implements kafka.Rebalancer: the partitions start afresh, from their committed
// offsets (the consumer resumes there).
func (p *Pipeline) Assigned(_ context.Context, partitions []int32) {
	p.acks.assign(partitions)
	p.Logger.Info("stream: partitions assigned", "partitions", partitions)
}

// Revoked implements kafka.Rebalancer: it stops taking new batches of the partitions, waits up to
// ShutdownTimeout for their in-flight batches to become durable, commits them synchronously and
// forgets the partitions, before the next owner starts. Batches that did not finish in time are not
// committed: the next owner reads them again and the stores dedupe them.
func (p *Pipeline) Revoked(ctx context.Context, partitions []int32) {
	p.acks.revoke(partitions)
	dctx, cancel := context.WithTimeout(ctx, p.cfg.ShutdownTimeout)
	defer cancel()
	if err := p.acks.wait(dctx, partitions); err != nil {
		p.Logger.Warn("stream: revoked partitions did not drain in time; their uncommitted records will be read again",
			"partitions", partitions, "err", err)
	}
	// The commit gets its own deadline: the drain's may be spent, and what is durable must still
	// be committed before the next owner starts.
	cctx, ccancel := context.WithTimeout(context.WithoutCancel(ctx), finalCommitTimeout)
	defer ccancel()
	p.commitMu.Lock()
	defer p.commitMu.Unlock()
	if err := p.commitLocked(cctx, partitions); err != nil {
		p.Logger.Warn("stream: commit on revoke failed; the next owner reads the records again", "partitions", partitions, "err", err)
	}
	p.acks.forget(partitions)
	p.Logger.Info("stream: partitions revoked", "partitions", partitions)
}

// Lost implements kafka.Rebalancer: the group already gave the partitions away, so nothing can be
// committed; their in-flight batches finish (harmless, deduplicated) but are not committed.
func (p *Pipeline) Lost(_ context.Context, partitions []int32) {
	// Under commitMu: a commit in progress finishes first, and none after it sees these partitions.
	p.commitMu.Lock()
	p.acks.forget(partitions)
	p.commitMu.Unlock()
	p.Logger.Warn("stream: partitions lost", "partitions", partitions)
}

// maybeCommit commits the committable offsets when CommitInterval has passed since the last
// commit. It never waits for a commit in progress: that one carries the same offsets or older,
// and the next call catches up.
func (p *Pipeline) maybeCommit(ctx context.Context) {
	if !p.commitMu.TryLock() {
		return
	}
	defer p.commitMu.Unlock()
	if p.Clock.Now().Sub(p.lastCommit) < p.cfg.CommitInterval {
		return
	}
	_ = p.commitLocked(ctx, nil) // logged and counted inside; the next commit retries
}

// commitLocked commits the ack tracker's committable offsets (only partitions', when given).
// The caller holds commitMu.
func (p *Pipeline) commitLocked(ctx context.Context, partitions []int32) error {
	if p.cons == nil {
		return nil
	}
	offs := p.acks.committable()
	if partitions != nil {
		for part := range offs {
			if !slices.Contains(partitions, part) {
				delete(offs, part)
			}
		}
	}
	if len(offs) == 0 {
		return nil
	}
	p.lastCommit = p.Clock.Now() // an attempt: a failing broker is retried one interval later, not per batch
	if err := p.cons.CommitOffsets(ctx, offs); err != nil {
		p.Metrics.Commits.WithLabelValues("error").Inc()
		p.Logger.Warn("stream: offset commit failed; retrying with the next commit", "err", err)
		return err
	}
	p.acks.markCommitted(offs)
	p.Metrics.Commits.WithLabelValues("ok").Inc()
	return nil
}
