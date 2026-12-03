package kafkapub

import "sync"

// Deduper is the consumer side of at-least-once delivery (task 05.08): it remembers the event_ids
// a reader has handled, so a redelivered event (a relay crash between publish and mark, a
// leadership change) is recognised and skipped. It keeps the most recent capacity ids, so memory
// is bounded; a duplicate arriving later than that window is not caught. A reader that needs a
// guarantee across restarts stores event_ids durably instead (e.g. a unique column, ADR-009).
// Safe for concurrent use.
type Deduper struct {
	mu    sync.Mutex
	seen  map[string]struct{}
	ring  []string // the remembered ids, oldest at next once full
	next  int
	dups  int64
	limit int
}

// NewDeduper returns a Deduper remembering the last capacity event ids (at least 1).
func NewDeduper(capacity int) *Deduper {
	capacity = max(capacity, 1)
	return &Deduper{seen: make(map[string]struct{}, capacity), ring: make([]string, 0, capacity), limit: capacity}
}

// Seen reports whether eventID was seen before (a duplicate: skip it), and remembers it if not.
func (d *Deduper) Seen(eventID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.seen[eventID]; ok {
		d.dups++
		return true
	}
	if len(d.ring) < d.limit {
		d.ring = append(d.ring, eventID)
	} else {
		delete(d.seen, d.ring[d.next]) // forget the oldest
		d.ring[d.next] = eventID
		d.next = (d.next + 1) % d.limit
	}
	d.seen[eventID] = struct{}{}
	return false
}

// Duplicates returns how many duplicates Seen has reported.
func (d *Deduper) Duplicates() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dups
}
