package kafkapub_test

import (
	"testing"

	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
)

// TestDeduper_RemembersTheLastCapacityEventIDs: a repeat within the window is a duplicate; the
// window holds the most recent capacity ids, the oldest forgotten first, so memory stays bounded.
func TestDeduper_RemembersTheLastCapacityEventIDs(t *testing.T) {
	t.Parallel()
	d := kafkapub.NewDeduper(2)
	steps := []struct {
		id  string
		dup bool
	}{
		{"evt_1", false}, {"evt_1", true}, // a redelivery
		{"evt_2", false}, {"evt_3", false}, // evt_1 is now the oldest beyond capacity: forgotten
		{"evt_2", true}, {"evt_1", false},
	}
	for i, s := range steps {
		if got := d.Seen(s.id); got != s.dup {
			t.Errorf("step %d: Seen(%s) = %v, want %v", i, s.id, got, s.dup)
		}
	}
	if d.Duplicates() != 2 {
		t.Errorf("Duplicates() = %d, want 2", d.Duplicates())
	}
}
