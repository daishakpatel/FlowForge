package load

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The generator must offer its rate within ±5 % (09.03 §8), measured by how many calls start.
func TestOpen_RateWithinFivePercent(t *testing.T) {
	t.Parallel()
	for _, rate := range []float64{50, 400} {
		var first atomic.Int64 // calls in the first of the two seconds: a burst would put them all there
		start := time.Now()
		st := Open(context.Background(), rate, 2*time.Second, 64, func(time.Time) {
			if time.Since(start) < time.Second {
				first.Add(1)
			}
		})
		if got := float64(first.Load()); got < rate*0.95 || got > rate*1.05 {
			t.Errorf("rate %v: %v calls in the first second, want %v ± 5%%", rate, got, rate)
		}
		if st.Achieved < rate*0.95 || st.Achieved > rate*1.05 || st.Behind {
			t.Errorf("rate %v: stats %+v", rate, st)
		}
	}
}

// A stalled system must not lower the offered rate or hide its delay: arrivals keep their
// schedule and each latency is measured from its intended start (no coordinated omission).
func TestOpen_LatencyFromIntendedStart(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		stall  time.Duration
		behind bool // a lag past MaxLag changes the offered pattern; a shorter one only shows in latency
	}{{300 * time.Millisecond, false}, {1200 * time.Millisecond, true}} {
		t.Run(tc.stall.String(), func(t *testing.T) {
			t.Parallel()
			var rec Recorder
			gate := make(chan struct{})
			var once sync.Once
			time.AfterFunc(tc.stall, func() { close(gate) })
			st := Open(context.Background(), 100, 2*time.Second, 1, func(intended time.Time) {
				once.Do(func() { <-gate }) // the first call holds the only slot for the stall
				rec.Add(time.Since(intended))
			})
			if rec.N() < 190 || rec.N() > 210 {
				t.Fatalf("%d samples, want 200 ± 5 %%", rec.N())
			}
			if p99 := rec.Quantile(0.99); p99 < tc.stall-50*time.Millisecond {
				t.Errorf("p99 %v hides the %v stall", p99, tc.stall)
			}
			if st.MaxLag < tc.stall-50*time.Millisecond {
				t.Errorf("max lag %v, want about %v", st.MaxLag, tc.stall)
			}
			if st.Behind != tc.behind {
				t.Errorf("stats %+v: behind = %v after a %v stall, want %v", st, st.Behind, tc.stall, tc.behind)
			}
		})
	}
}

func TestRecorder_NearestRankQuantiles(t *testing.T) {
	t.Parallel()
	var r Recorder
	for i := 100; i >= 1; i-- { // out of order on purpose
		r.Add(time.Duration(i) * time.Millisecond)
	}
	for q, want := range map[float64]time.Duration{0.5: 50, 0.95: 95, 0.99: 99, 1: 100, 0: 1} {
		if got := r.Quantile(q); got != want*time.Millisecond {
			t.Errorf("q%v = %v, want %vms", q, got, int(want))
		}
	}
	s := r.Summary("x")
	if s["x_n"] != 100 || s["x_p50_ms"] != 50 || s["x_p95_ms"] != 95 || s["x_p99_ms"] != 99 || s["x_max_ms"] != 100 {
		t.Errorf("summary %v", s)
	}
	var empty Recorder
	if empty.Quantile(0.5) != 0 || empty.Summary("x")["x_n"] != 0 {
		t.Error("empty recorder")
	}
}

func TestSave_WritesTheScenarioFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	f := File{Scenario: "L0", Title: "sample", Runs: []Run{{Rep: 1, Params: map[string]any{"rate": 10},
		Metrics: map[string]float64{"p95_ms": 12.5}, Valid: true}}}
	if err := Save(dir, f); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "L0.json")) //nolint:gosec // G304: the test's own temp dir
	if err != nil {
		t.Fatal(err)
	}
	var got File
	if err := json.Unmarshal(b, &got); err != nil || got.Runs[0].Metrics["p95_ms"] != 12.5 || got.Runs[0].At.IsZero() {
		t.Errorf("round trip %+v, %v", got, err)
	}
}

// go test runs each package in its own directory, so a relative FF_BENCH_OUT or FF_BENCH_PROFILE
// (make bench-smoke's tmp/bench-smoke) must mean the repository's, not test/e2e's.
func TestFromEnv_RelativeDirsAreTheRepositorys(t *testing.T) {
	t.Setenv("FF_BENCH_OUT", "tmp/bench-smoke")
	t.Setenv("FF_BENCH_PROFILE", "tmp/profiles")
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	s := FromEnv()
	if want := filepath.Join(root, "tmp", "bench-smoke"); s.Out != want {
		t.Errorf("Out = %q, want %q", s.Out, want)
	}
	if want := filepath.Join(root, "tmp", "profiles"); s.Profile != want {
		t.Errorf("Profile = %q, want %q", s.Profile, want)
	}
	t.Setenv("FF_BENCH_OUT", "/abs/dir")
	if s := FromEnv(); s.Out != "/abs/dir" {
		t.Errorf("absolute Out = %q, kept as given", s.Out)
	}
}

// A rep spans a host sleep when the wall clock moved further than the monotonic clock: awake, the
// two agree; a start read without its monotonic reading (Round(0)) cannot tell, so it gives 0.
func TestSlept_ZeroWhenAwake(t *testing.T) {
	t0 := time.Now()
	time.Sleep(20 * time.Millisecond)
	if d := Slept(t0, time.Now()); d < -time.Millisecond || d > time.Millisecond {
		t.Errorf("Slept = %v while awake, want about 0", d)
	}
	if d := Slept(t0.Round(0).Add(-time.Minute), t0); d != 0 {
		t.Errorf("Slept without a monotonic start = %v, want 0 (cannot tell)", d)
	}
}
