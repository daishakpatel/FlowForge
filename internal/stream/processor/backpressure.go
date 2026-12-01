package processor

// Backpressure (FR-KAFKA-11): the fetch pauses while the pipeline is saturated and resumes once it
// has drained, with a gap between the two thresholds (hysteresis) so it does not flap.
//
//   - The fullest stage queue: pause at 3/4 of its depth, resume once every queue is at 1/4 or
//     less. The fullest, not the total: each partition is pinned to one worker, so one slow worker
//     saturates its partitions while the other queues stay empty.
//   - The sink's backlog (the aggregator's dirty set, 05.05): pause at BacklogMax, resume below 90 %.
//
// A full queue also blocks the fetch on its own; pausing additionally stops the client fetching
// (and buffering) more, while the consumer stays in its group.

// shouldPause decides the next pause state from the current one, given the fullest queue's length
// and the queues' depth. backlog < 0 means no backlog signal.
func shouldPause(paused bool, fullest, depth, backlog, backlogMax int) bool {
	hasBacklog := backlog >= 0 && backlogMax > 0
	high := fullest*4 >= depth*3 || (hasBacklog && backlog >= backlogMax)
	low := fullest*4 <= depth && (!hasBacklog || backlog*10 < backlogMax*9)
	switch {
	case !paused && high:
		return true
	case paused && low:
		return false
	}
	return paused
}

// applyPressure pauses or resumes cons as shouldPause says, and exports the state. Fetch
// goroutine only.
func (p *Pipeline) applyPressure(cons Consumer, decodeQ, persistQ []chan *unit) {
	queued, fullest := 0, 0
	for _, qs := range [][]chan *unit{decodeQ, persistQ} {
		for _, q := range qs {
			queued, fullest = queued+len(q), max(fullest, len(q))
		}
	}
	backlog := -1
	if p.Backlog != nil {
		backlog = p.Backlog()
	}
	p.Metrics.Queued.Set(float64(queued))
	next := shouldPause(p.paused, fullest, p.cfg.QueueDepth, backlog, p.cfg.BacklogMax)
	if next == p.paused {
		return
	}
	p.paused = next
	if next {
		cons.PauseFetch()
		p.Metrics.Backpressure.Set(1)
		p.Metrics.Pauses.Inc()
		p.Logger.Debug("stream: backpressure: fetch paused", "queued_batches", queued, "fullest_queue", fullest, "backlog", backlog)
		return
	}
	cons.ResumeFetch()
	p.Metrics.Backpressure.Set(0)
	p.Logger.Debug("stream: backpressure released: fetch resumed", "queued_batches", queued, "backlog", backlog)
}
