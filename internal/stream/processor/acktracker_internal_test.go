package processor

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"
)

// TestAckTracker_NeverCommitsPastAGap is task 05.06 §8's property test: units of several
// partitions complete in a random order, and after every completion the committable offset of each
// partition is exactly the end of its completed prefix: never past an unfinished unit.
func TestAckTracker_NeverCommitsPastAGap(t *testing.T) {
	t.Parallel()
	for seed := range uint64(200) {
		r := rand.New(rand.NewPCG(seed, 6)) //nolint:gosec // G404: seeded test randomness
		tr := newAckTracker()
		type unit struct {
			tk          ticket
			first, last int64
			done        bool
		}
		var units []*unit
		next := map[int32]int64{}
		for range 60 {
			p := int32(r.IntN(3)) // #nosec G115 -- 0..2
			n := int64(1 + r.IntN(5))
			first := next[p]
			tk, ok := tr.begin(p, first+n-1)
			if !ok {
				t.Fatalf("seed %d: begin refused an owned partition", seed)
			}
			units = append(units, &unit{tk: tk, first: first, last: first + n - 1})
			next[p] = first + n
		}
		for _, i := range r.Perm(len(units)) {
			units[i].done = true
			tr.done(units[i].tk)
			got := tr.committable()
			for p := range next {
				want := int64(-1) // nothing committable until the first unit is done
				for _, u := range units {
					if u.tk.partition != p {
						continue
					}
					if !u.done {
						break
					}
					want = u.last + 1
				}
				c, ok := got[p]
				if (want == -1) != !ok || (ok && c != want) {
					t.Fatalf("seed %d, partition %d: committable %d (%v), want %d", seed, p, c, ok, want)
				}
			}
		}
	}
}

// TestAckTracker_CommittedIsNotOfferedAgain: once marked committed, an offset is not committable
// again, and a later completion offers only the new end.
func TestAckTracker_CommittedIsNotOfferedAgain(t *testing.T) {
	t.Parallel()
	tr := newAckTracker()
	a, _ := tr.begin(0, 9)
	b, _ := tr.begin(0, 19)
	tr.done(a)
	tr.markCommitted(tr.committable())
	if c := tr.committable(); len(c) != 0 {
		t.Errorf("committable after commit: %v", c)
	}
	tr.done(b)
	if c := tr.committable(); c[0] != 20 {
		t.Errorf("committable %v, want 0→20", c)
	}
}

// TestAckTracker_RevokeDrainsThenForgets: a revoked partition takes no new units, waiting
// returns once its in-flight units are done, and a unit of a forgotten (lost) partition is
// ignored when it completes.
func TestAckTracker_RevokeDrainsThenForgets(t *testing.T) {
	t.Parallel()
	tr := newAckTracker()
	a, _ := tr.begin(1, 4)
	tr.revoke([]int32{1})
	if _, ok := tr.begin(1, 9); ok {
		t.Error("begin accepted a revoked partition")
	}
	waited := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		waited <- tr.wait(ctx, []int32{1})
	}()
	tr.done(a)
	if err := <-waited; err != nil {
		t.Fatalf("wait: %v", err)
	}
	if c := tr.committable(); c[1] != 5 {
		t.Errorf("committable %v, want 1→5", c)
	}
	tr.forget([]int32{1})
	tr.assign([]int32{1}) // the partition comes back: a fresh start
	b, _ := tr.begin(1, 30)
	tr.forget([]int32{1}) // lost
	tr.done(b)
	if c := tr.committable(); len(c) != 0 {
		t.Errorf("a lost partition's unit became committable: %v", c)
	}
}

// TestAckTracker_WaitHonoursItsContext: a drain that cannot finish ends with its context.
func TestAckTracker_WaitHonoursItsContext(t *testing.T) {
	t.Parallel()
	tr := newAckTracker()
	tr.begin(0, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tr.wait(ctx, []int32{0}); err == nil {
		t.Error("wait returned nil with a unit in flight and its context done")
	}
}
