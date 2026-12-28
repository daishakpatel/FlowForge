// Package load is the 09.03 load-test toolkit: an open-loop arrival generator, an exact
// latency recorder and the result files that scripts/bench/report.go turns into
// docs/testing/performance-report.md. The scenarios themselves run against real binaries in
// test/e2e (load_*_test.go, build tags e2e and load); docs/testing/benchmark-methodology.md says
// how they are run and read.
package load

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Stats describes what Open actually offered.
type Stats struct {
	Offered  float64       // requested arrivals per second
	Arrivals int           // calls started
	Achieved float64       // arrivals per second of dispatch time
	MaxLag   time.Duration // largest delay between an arrival's intended start and its dispatch
	Behind   bool          // MaxLag over load.MaxLag: the generator or the in-flight cap could not keep up
}

// MaxLag is how far the generator may fall behind its schedule before a rep is not valid. A
// shorter lag (the generator's goroutine waiting for a CPU) already counts against the system,
// since latencies run from the intended start; a longer one changes the load that was offered.
const MaxLag = time.Second

// Open calls fn at a fixed arrival rate for d, each call in its own goroutine, at most
// maxInFlight at once, and returns when every call has returned. The schedule never adapts to the
// system: arrival i is intended for start + i/rate, and fn receives that instant, so a latency
// measured from it includes any time the call waited for a slot (no coordinated omission).
func Open(ctx context.Context, rate float64, d time.Duration, maxInFlight int, fn func(intended time.Time)) Stats {
	st := Stats{Offered: rate}
	if rate <= 0 || maxInFlight <= 0 {
		return st
	}
	interval := time.Duration(float64(time.Second) / rate)
	n := int(rate * d.Seconds())
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	timer := time.NewTimer(0)
	defer timer.Stop()
	<-timer.C
	start := time.Now()
	var last time.Time
arrivals:
	for i := range n {
		at := start.Add(time.Duration(i) * interval)
		if wait := time.Until(at); wait > 0 {
			timer.Reset(wait)
			select {
			case <-ctx.Done():
				break arrivals
			case <-timer.C:
			}
		}
		select {
		case <-ctx.Done():
			break arrivals
		case sem <- struct{}{}:
		}
		last = time.Now()
		st.MaxLag = max(st.MaxLag, last.Sub(at))
		st.Arrivals++
		wg.Go(func() {
			defer func() { <-sem }()
			fn(at)
		})
	}
	wg.Wait()
	if st.Arrivals > 0 {
		st.Achieved = float64(st.Arrivals) / (last.Sub(start) + interval).Seconds()
	}
	st.Behind = st.MaxLag > MaxLag
	return st
}

// Recorder keeps every latency, so its quantiles are exact (nearest rank) rather than estimated
// from buckets. A scenario records at most a few hundred thousand samples (a few MB). Safe for
// concurrent use.
type Recorder struct {
	mu sync.Mutex
	d  []time.Duration
}

// Add records one latency.
func (r *Recorder) Add(d time.Duration) {
	r.mu.Lock()
	r.d = append(r.d, d)
	r.mu.Unlock()
}

// N is the number of samples.
func (r *Recorder) N() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.d)
}

// Quantile is the nearest-rank q-quantile: the smallest sample with at least q·n samples at or
// below it (q=0 is the minimum, 1 the maximum). Zero without samples.
func (r *Recorder) Quantile(q float64) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.d) == 0 {
		return 0
	}
	slices.Sort(r.d)
	rank := max(int(math.Ceil(q*float64(len(r.d)))), 1)
	return r.d[min(rank, len(r.d))-1]
}

// Summary returns <prefix>_n and <prefix>_{p50,p95,p99,max}_ms.
func (r *Recorder) Summary(prefix string) map[string]float64 {
	out := map[string]float64{prefix + "_n": float64(r.N())}
	for name, q := range map[string]float64{"p50": 0.5, "p95": 0.95, "p99": 0.99, "max": 1} {
		out[prefix+"_"+name+"_ms"] = Ms(r.Quantile(q))
	}
	return out
}

// Ms is d in milliseconds, rounded to 0.01 ms.
func Ms(d time.Duration) float64 { return math.Round(float64(d)/1e4) / 100 }

// File is docs/testing/results/<Scenario>.json: every repetition of one scenario.
type File struct {
	Scenario string `json:"scenario"` // L1a, L5b, ...
	Title    string `json:"title"`
	Runs     []Run  `json:"runs"`
}

// Run is one repetition.
type Run struct {
	Rep     int                `json:"rep"`
	At      time.Time          `json:"at"`
	Commit  string             `json:"commit,omitempty"`
	LoadAvg string             `json:"load_avg,omitempty"` // the host's 1/5/15-minute load when the rep ended
	Params  map[string]any     `json:"params"`
	Metrics map[string]float64 `json:"metrics"`
	Valid   bool               `json:"valid"`           // false when the generator fell behind or a check failed
	Notes   string             `json:"notes,omitempty"` // why a rep is not valid, or what to know about it
}

// Save writes f to dir/<Scenario>.json, replacing an earlier file, and stamps runs without a time.
func Save(dir string, f File) error {
	for i := range f.Runs {
		if f.Runs[i].At.IsZero() {
			f.Runs[i].At = time.Now().UTC()
		}
	}
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: a results directory in the repository
		return err
	}
	return os.WriteFile(filepath.Join(dir, f.Scenario+".json"), append(b, '\n'), 0o644) //nolint:gosec // G306: committed results
}

// Settings are the FF_BENCH_* knobs every scenario reads (docs/testing/benchmark-methodology.md).
type Settings struct {
	Warmup   time.Duration // FF_BENCH_WARMUP, 60s: load before measuring
	Duration time.Duration // FF_BENCH_DURATION, 5m: the measured steady state
	Reps     int           // FF_BENCH_REPS, 3
	Trials   int           // FF_BENCH_TRIALS, 20: failover and recovery trials per rep
	Events   int           // FF_BENCH_EVENTS, 1000000: the L5b backlog that is drained and replayed
	Out      string        // FF_BENCH_OUT, docs/testing/results
	Commit   string        // FF_BENCH_COMMIT, set by scripts/bench/run-all.sh
	Profile  string        // FF_BENCH_PROFILE: a directory; when set, CPU and heap profiles of the services go there
}

// FromEnv reads Settings, with the methodology's defaults for unset or unparsable values.
func FromEnv() Settings {
	dur := func(k string, def time.Duration) time.Duration {
		if d, err := time.ParseDuration(os.Getenv(k)); err == nil && d > 0 {
			return d
		}
		return def
	}
	num := func(k string, def int) int {
		if n, err := strconv.Atoi(os.Getenv(k)); err == nil && n > 0 {
			return n
		}
		return def
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..")
	dir := func(k, def string) string { // relative to the repository, not the test's package directory
		d := os.Getenv(k)
		if d == "" {
			d = def
		}
		if d != "" && !filepath.IsAbs(d) {
			d = filepath.Join(root, d)
		}
		return d
	}
	out := dir("FF_BENCH_OUT", filepath.Join("docs", "testing", "results"))
	return Settings{Warmup: dur("FF_BENCH_WARMUP", time.Minute), Duration: dur("FF_BENCH_DURATION", 5*time.Minute),
		Reps: num("FF_BENCH_REPS", 3), Trials: num("FF_BENCH_TRIALS", 20), Events: num("FF_BENCH_EVENTS", 1_000_000), Out: out, Commit: os.Getenv("FF_BENCH_COMMIT"), Profile: dir("FF_BENCH_PROFILE", "")}
}

// Slept is how much longer the wall clock ran than the monotonic clock between start and now:
// about 0 while the host stays awake, the time asleep when it slept (on macOS the monotonic clock
// stops during sleep, and so does Docker's VM, so a rep that spans a sleep measured nothing).
func Slept(start, now time.Time) time.Duration {
	return now.Round(0).Sub(start.Round(0)) - now.Sub(start)
}

// HostLoad is the host's load average ("1m 5m 15m"), or "" where it cannot be read. A busy host
// skews every number, so each rep records it.
func HostLoad() string {
	if b, err := os.ReadFile("/proc/loadavg"); err == nil {
		return strings.Join(strings.Fields(string(b))[:3], " ")
	}
	out, err := exec.CommandContext(context.Background(), "sysctl", "-n", "vm.loadavg").Output() // macOS: "{ 1.2 1.5 1.9 }"
	if err != nil {
		return ""
	}
	return strings.Trim(strings.TrimSpace(string(out)), "{} ")
}

// Rate is n events over d, per second.
func Rate(n int, d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return math.Round(float64(n)/d.Seconds()*100) / 100
}

// Check returns an error naming the stats when the generator fell short of its rate by more than
// 5 % or fell behind its schedule; such a rep is recorded but marked not valid.
func (s Stats) Check() error {
	if s.Arrivals == 0 || s.Achieved < s.Offered*0.95 || s.Behind {
		return fmt.Errorf("generator: offered %.1f/s, achieved %.1f/s, max lag %v", s.Offered, s.Achieved, s.MaxLag)
	}
	return nil
}
