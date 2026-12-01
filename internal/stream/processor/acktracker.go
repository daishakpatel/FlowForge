package processor

import (
	"context"
	"slices"
	"sync"
)

// ticket names one unit of work (one partition's records from one poll) handed to the stages.
type ticket struct {
	partition int32
	epoch     uint64 // the partition's ownership epoch when the unit began
	id        uint64
}

// ackTracker decides which offsets may be committed (task 05.06). Per partition it keeps the
// in-flight units in the order they began (offset order) and offers to commit only the end of the
// completed prefix: a unit that completes early waits for every earlier one, so an offset is
// never committed while a lower one of its partition is unfinished (ADR-011, FR-KAFKA-12).
//
// A revoked partition takes no new units; a lost or forgotten one drops its state, and units of an
// older ownership epoch that complete later are ignored. Safe for concurrent use.
type ackTracker struct {
	mu      sync.Mutex
	parts   map[int32]*partAcks
	ids     uint64
	epochs  uint64
	changed chan struct{} // closed and replaced on every completion: wakes waiters
}

type partAcks struct {
	epoch     uint64
	owned     bool
	units     []unitAck // began, not yet in the completed prefix, in offset order
	ready     int64     // next offset to read after the completed prefix; -1 before any
	committed int64     // the last ready value committed; -1 before any
}

type unitAck struct {
	id        uint64
	last      int64
	done      bool
	abandoned bool // will never complete (shutdown cut it off): a permanent gap, not pending
}

func newAckTracker() *ackTracker {
	return &ackTracker{parts: map[int32]*partAcks{}, changed: make(chan struct{})}
}

// fresh returns new, owned state for a partition; the caller holds mu.
func (t *ackTracker) fresh() *partAcks {
	t.epochs++
	return &partAcks{epoch: t.epochs, owned: true, ready: -1, committed: -1}
}

// begin registers a unit of partition ending at offset last, unless the partition is revoked.
// A partition never seen before counts as assigned (the first poll can precede the callback).
func (t *ackTracker) begin(partition int32, last int64) (ticket, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	pa := t.parts[partition]
	if pa == nil {
		pa = t.fresh()
		t.parts[partition] = pa
	}
	if !pa.owned {
		return ticket{}, false
	}
	t.ids++
	pa.units = append(pa.units, unitAck{id: t.ids, last: last})
	return ticket{partition: partition, epoch: pa.epoch, id: t.ids}, true
}

// done marks tk's unit durable and advances its partition's completed prefix.
func (t *ackTracker) done(tk ticket) {
	t.mu.Lock()
	defer t.mu.Unlock()
	pa := t.parts[tk.partition]
	if pa == nil || pa.epoch != tk.epoch {
		return // the partition was lost or reassigned since: not ours to commit
	}
	for i := range pa.units {
		if pa.units[i].id == tk.id {
			pa.units[i].done = true
			break
		}
	}
	n := 0
	for n < len(pa.units) && pa.units[n].done {
		pa.ready = pa.units[n].last + 1
		n++
	}
	pa.units = pa.units[n:]
	t.signal()
}

// committable returns, per partition, the next offset whose predecessors are all durable, where
// it is newer than the last commit.
func (t *ackTracker) committable() map[int32]int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := map[int32]int64{}
	for p, pa := range t.parts {
		if pa.ready > pa.committed {
			out[p] = pa.ready
		}
	}
	return out
}

// markCommitted records offsets as committed (only forward).
func (t *ackTracker) markCommitted(offsets map[int32]int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for p, off := range offsets {
		if pa := t.parts[p]; pa != nil && off > pa.committed {
			pa.committed = off
		}
	}
}

// assign starts partitions afresh (OnPartitionsAssigned); ones already owned are left alone.
func (t *ackTracker) assign(partitions []int32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range partitions {
		if pa := t.parts[p]; pa == nil || !pa.owned {
			t.parts[p] = t.fresh()
		}
	}
}

// revoke stops new units of partitions; their in-flight units still complete.
func (t *ackTracker) revoke(partitions []int32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range partitions {
		if pa := t.parts[p]; pa != nil {
			pa.owned = false
		}
	}
}

// forget drops partitions' state, after a revoke's commit or when they are lost, and keeps them
// unowned until assigned again: a unit still completing is ignored (new epoch), and records of
// theirs polled before the revoke are refused rather than taken for a fresh assignment.
func (t *ackTracker) forget(partitions []int32) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range partitions {
		pa := t.fresh()
		pa.owned = false
		t.parts[p] = pa
	}
	t.signal()
}

// abandon gives up on tk's unit: it is no longer waited for, and the partition's commits stop
// before it, so its records are read again.
func (t *ackTracker) abandon(tk ticket) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if pa := t.parts[tk.partition]; pa != nil && pa.epoch == tk.epoch {
		for i := range pa.units {
			if pa.units[i].id == tk.id {
				pa.units[i].abandoned = true
			}
		}
	}
	t.signal()
}

// signal wakes waiters; the caller holds mu.
func (t *ackTracker) signal() {
	close(t.changed)
	t.changed = make(chan struct{})
}

// pending returns how many units of partitions (all when none given) are in flight.
func (t *ackTracker) pending(partitions ...int32) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for p, pa := range t.parts {
		if len(partitions) == 0 || slices.Contains(partitions, p) {
			for _, u := range pa.units {
				if !u.done && !u.abandoned {
					n++
				}
			}
		}
	}
	return n
}

// wait blocks until partitions (all when nil) have no unit in flight, or ctx ends.
func (t *ackTracker) wait(ctx context.Context, partitions []int32) error {
	for {
		t.mu.Lock()
		changed := t.changed
		t.mu.Unlock()
		if t.pending(partitions...) == 0 {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
