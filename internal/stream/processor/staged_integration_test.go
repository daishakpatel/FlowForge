//go:build integration

package processor_test

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
)

// publishSpread publishes n valid ticks keyed over 60 symbols, so every partition gets some, in
// chunks (the test's own memory stays small).
func (e *env) publishSpread(t *testing.T, n int, prefix string) {
	t.Helper()
	base := e.now.Add(-time.Hour)
	for start := 0; start < n; start += 5000 {
		var recs []*kgo.Record
		for i := start; i < min(n, start+5000); i++ {
			sym := fmt.Sprintf("S%c%c", 'A'+i%60/26, 'A'+i%60%26)
			recs = append(recs, &kgo.Record{Topic: e.ticks, Key: []byte(sym),
				Value: tickValue(fmt.Sprintf("%s-%06d", prefix, i), sym, "100.5", base.Add(time.Duration(i)*time.Millisecond), 1)})
		}
		if err := e.kp.Produce(t.Context(), recs...); err != nil {
			t.Fatal(err)
		}
	}
}

// lag returns the group's uncommitted records over every partition of the ticks topic.
func (e *env) lag(t *testing.T, group string) int64 {
	t.Helper()
	adm, err := kafka.NewAdmin(e.k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	ends, err := adm.ListEndOffsets(t.Context(), e.ticks)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := adm.FetchOffsets(t.Context(), group)
	if err != nil {
		t.Fatal(err)
	}
	var lag int64
	ends.Each(func(o kadm.ListedOffset) {
		c, ok := committed.Lookup(e.ticks, o.Partition)
		at := int64(0)
		if ok {
			at = c.At
		}
		lag += o.Offset - at
	})
	return lag
}

// TestStaged_SlowDatabaseKeepsMemoryBoundedAndLosesNothing is task 05.06 §8's slow-DB test: with
// 2 s of latency on every database round trip (the test proxy, in place of Toxiproxy), the stage
// queues stay within capacity, the fetch pauses (backpressure_active = 1), the heap stays under
// the bound; once the latency goes, every tick is stored and the fetch resumes.
func TestStaged_SlowDatabaseKeepsMemoryBoundedAndLosesNothing(t *testing.T) {
	e := newEnv(t, 3)
	const n = 60_000
	e.publishSpread(t, n, "slow")
	proxy, dsn := tc.ProxyDSN(t, e.dsn)
	pool, err := pg.NewPool(t.Context(), config.Secret(dsn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	proxy.SetLatency(2 * time.Second)
	m, stop := e.startWith(t, "slow", pool, func(c *processor.Config) { c.QueueDepth, c.DecodeWorkers, c.PersistWorkers = 4, 2, 2 })
	t.Cleanup(func() { _ = stop() })

	tc.WaitFor(t, func() bool { return testutil.ToFloat64(m.Backpressure) == 1 }, 2*time.Minute)
	// The bound (stream-backpressure.md): 16 queued batches of at most 500 ticks, plus the client's
	// fetch buffers (16 MiB a response); 64 MiB leaves room for the runtime and the test itself.
	const bound = 64 << 20
	var peak uint64
	paused := 0   // a slow database still makes progress: the fetch resumes briefly whenever the queues drain to 1/4
	for range 5 { // sample the heap while the stall lasts
		_ = clock.Real{}.Sleep(t.Context(), time.Second) // measuring over time, not synchronizing
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		peak = max(peak, ms.HeapAlloc)
		if q := testutil.ToFloat64(m.Queued); q > 16 {
			t.Errorf("%v batches queued; the queues hold 16", q)
		}
		if testutil.ToFloat64(m.Backpressure) == 1 {
			paused++
		}
	}
	t.Logf("fetch paused in %d of 5 samples", paused)
	grew := int64(peak) - int64(base.HeapAlloc) // #nosec G115 -- heap sizes are far below 2^63
	t.Logf("heap grew %d MiB while stalled (bound %d MiB)", grew>>20, bound>>20)
	if grew > bound {
		t.Errorf("heap grew %d bytes while stalled; the bound is %d", grew, bound)
	}

	proxy.SetLatency(0)
	tc.WaitFor(t, func() bool { return e.rows(t) == n }, 3*time.Minute)
	tc.WaitFor(t, func() bool { return testutil.ToFloat64(m.Backpressure) == 0 }, time.Minute)
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// TestStaged_RebalanceUnderLoadLosesNothing is task 05.06 §8's rebalance test: a second processor
// joins the group mid-load; afterwards every tick is stored, every partition's committed offset
// reaches its end (none stuck), and the duplicates the move causes stay few and are absorbed.
func TestStaged_RebalanceUnderLoadLosesNothing(t *testing.T) {
	e := newEnv(t, 6)
	const n = 40_000
	e.publishSpread(t, n, "rb")
	fast := func(c *processor.Config) { c.BatchSize, c.CommitInterval = 200, 200*time.Millisecond }
	mA, stopA := e.startWith(t, "rb", e.pool, fast)
	t.Cleanup(func() { _ = stopA() })
	tc.WaitFor(t, func() bool { return e.rows(t) > n/10 }, 2*time.Minute)
	mB, stopB := e.startWith(t, "rb", e.pool, fast)
	t.Cleanup(func() { _ = stopB() })

	tc.WaitFor(t, func() bool { return e.rows(t) == n }, 3*time.Minute)
	tc.WaitFor(t, func() bool { return e.lag(t, "rb") == 0 }, time.Minute)
	insA, insB := testutil.ToFloat64(mA.Inserted), testutil.ToFloat64(mB.Inserted)
	dups := testutil.ToFloat64(mA.Duplicates) + testutil.ToFloat64(mB.Duplicates)
	t.Logf("inserted A %v, B %v; duplicates %v", insA, insB, dups)
	if insB == 0 {
		t.Error("the second processor never got a partition: no rebalance happened")
	}
	if insA+insB != n || dups > n/20 {
		t.Errorf("inserted %v (want %d), duplicates %v (want at most %d)", insA+insB, n, dups, n/20)
	}
	if err := stopB(); err != nil {
		t.Errorf("B: %v", err)
	}
	if err := stopA(); err != nil {
		t.Errorf("A: %v", err)
	}
}
