//go:build e2e && load

package e2e

// The 09.03 load scenarios for the workflow engine (docs/testing/benchmark-methodology.md):
// L1a dispatch latency with idle workers, L1b throughput, L2 worker scale, L3 API latency,
// L4 outbox→Kafka lag and WL worker-loss reassignment. Each rep is a fresh deployment (its own
// Postgres and processes, non-race binaries, the shipped timing defaults); results go to
// FF_BENCH_OUT/<scenario>.json. scripts/bench/run-all.sh runs them all; make bench-one runs one.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	workerv1 "github.com/daishakpatel/flowforge/internal/gen/proto/worker/v1"
	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
	"github.com/daishakpatel/flowforge/internal/worker/runtime"
	"github.com/daishakpatel/flowforge/test/load"
)

func init() { buildFlags = nil } // measure the binaries as shipped, without the race detector

// benchCapacity is each real worker's slots, as the Compose workers run (docker-compose.yml).
const benchCapacity = 4

// payload is each run's input: 1 KiB, so rows, events and results carry realistic bytes.
var payload = map[string]any{"payload": strings.Repeat("x", 1024)}

// benchHarness is a local-mode deployment with the shipped defaults in place of the harness's
// shortened test timings (00E §6: 500 ms scheduler tick, 15 s worker lease, 5 s heartbeat), info
// logs as in production, and a client that keeps its connections (the default keeps 2 per host,
// which would add TCP handshakes to the measured requests).
func benchHarness(t *testing.T) *Harness {
	t.Helper()
	h := New(t)
	h.Env = benchEnv()
	h.http = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConns: 1024, MaxIdleConnsPerHost: 1024, IdleConnTimeout: time.Minute}}
	return h
}

func benchEnv() map[string]string {
	env := map[string]string{"FF_LOG_LEVEL": "info", "FF_LOG_FORMAT": "json",
		"FF_SCHED_TICK": "500ms", "FF_WORKER_LEASE_TTL": "15s", "FF_WORKER_HEARTBEAT": "5s"}
	if load.FromEnv().Profile != "" {
		env["FF_PPROF_ENABLED"] = "true"
	}
	return env
}

// profileSeconds is each CPU profile's length: under the 30 s write timeout of the metrics servers
// (net/http/pprof refuses a profile that would outlast it).
const profileSeconds = 20

// profiles takes, when FF_BENCH_PROFILE names a directory, a CPU profile of each process starting
// at w0 (the measured window's start; profileSeconds long) and a heap profile right after it, as
// <scenario>-<process>.{cpu,heap}.pprof. The returned func waits for them.
func profiles(t *testing.T, s load.Settings, scenario string, w0 time.Time, procs ...*Proc) func() {
	t.Helper()
	if s.Profile == "" {
		return func() {}
	}
	if err := os.MkdirAll(s.Profile, 0o750); err != nil {
		t.Fatal(err)
	}
	get := func(p *Proc, path, kind string) {
		resp, err := http.Get("http://" + p.httpAddr + path) //nolint:gosec,noctx // the harness's own process
		if err != nil {
			t.Errorf("profile %s: %v", p.Name, err)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		f, err := os.Create(filepath.Join(s.Profile, fmt.Sprintf("%s-%s.%s.pprof", scenario, p.Name, kind)))
		if err == nil {
			_, err = io.Copy(f, resp.Body)
			err = errors.Join(err, f.Close())
		}
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Errorf("profile %s %s: %v (HTTP %d)", p.Name, kind, err, resp.StatusCode)
		}
	}
	var wg sync.WaitGroup
	for _, p := range procs {
		wg.Go(func() {
			time.Sleep(time.Until(w0))
			get(p, fmt.Sprintf("/debug/pprof/profile?seconds=%d", profileSeconds), "cpu")
			get(p, "/debug/pprof/heap", "heap")
		})
	}
	return wg.Wait
}

// reps runs fn for every variant (nil: one) Settings.Reps times, each in its own subtest, and
// saves the scenario file even when a rep fails (that rep is recorded as not valid).
func reps(t *testing.T, scenario, title string, variants []map[string]any, fn func(t *testing.T, s load.Settings, v map[string]any) load.Run) {
	t.Helper()
	s := load.FromEnv()
	if variants == nil {
		variants = []map[string]any{nil}
	}
	f := load.File{Scenario: scenario, Title: title}
	for _, v := range variants {
		for i := 1; i <= s.Reps; i++ {
			name := fmt.Sprintf("rep%d", i)
			for k, x := range v {
				name = fmt.Sprintf("%s=%v/%s", k, x, name)
			}
			var r load.Run
			var skipped bool
			start := time.Now()
			ok := t.Run(name, func(t *testing.T) {
				defer func() { skipped = t.Skipped() }() // runs on t.Skip's Goexit too
				r = fn(t, s, v)
			})
			switch {
			case skipped: // not a measurement: keep the committed results
				continue
			case r.Metrics == nil:
				r = load.Run{Params: v, Notes: "the rep failed before measuring; see the test log"}
			case !ok:
				r.Valid, r.Notes = false, strings.TrimPrefix(r.Notes+"; the rep's test failed; see the test log", "; ")
			}
			if slept := load.Slept(start, time.Now()); slept > time.Second {
				r.Valid, r.Notes = false, strings.TrimPrefix(fmt.Sprintf("%s; the host slept %s during the rep", r.Notes, slept.Round(time.Second)), "; ")
			}
			if r.Params == nil {
				r.Params = map[string]any{}
			}
			for k, x := range v { // the variant, so the report can judge the rep on it
				if _, set := r.Params[k]; !set {
					r.Params[k] = x
				}
			}
			r.Rep, r.At, r.Commit, r.LoadAvg = i, time.Now().UTC(), s.Commit, load.HostLoad()
			f.Runs = append(f.Runs, r)
			t.Logf("%s %s: valid=%v %v %s", scenario, name, r.Valid, r.Metrics, r.Notes)
		}
	}
	if len(f.Runs) == 0 {
		t.Skip("every rep skipped; results left as they were")
	}
	if err := load.Save(s.Out, f); err != nil {
		t.Fatal(err)
	}
}

// result is a rep's record: valid when the generator kept its rate and no request failed.
func result(params map[string]any, metrics map[string]float64, st load.Stats, failed int64) load.Run {
	r := load.Run{Params: params, Metrics: metrics, Valid: true}
	metrics["offered_per_s"], metrics["achieved_per_s"] = st.Offered, st.Achieved
	metrics["request_errors"] = float64(failed)
	metrics["generator_max_lag_ms"] = load.Ms(st.MaxLag)
	var notes []string
	if err := st.Check(); err != nil {
		r.Valid, notes = false, append(notes, err.Error())
	}
	if failed > 0 {
		r.Valid, notes = false, append(notes, fmt.Sprintf("%d requests failed", failed))
	}
	r.Notes = strings.Join(notes, "; ")
	return r
}

// dag10 is the benchmark workflow: start → step1..step8 → join, all noop (10 tasks).
func dag10(name string) map[string]any {
	tasks := []map[string]any{{"id": "start", "type": "noop"}}
	var steps []string
	for i := 1; i <= 8; i++ {
		id := fmt.Sprintf("step%d", i)
		steps = append(steps, id)
		tasks = append(tasks, map[string]any{"id": id, "type": "noop", "depends_on": []string{"start"}})
	}
	tasks = append(tasks, map[string]any{"id": "join", "type": "noop", "depends_on": steps})
	return map[string]any{"name": name, "on_failure": "fail", "tasks": tasks}
}

// drive starts runs of wf at rate (open loop) for the warm-up plus the measured window, records
// create-run latencies inside the window in create (when given), and returns the generator's
// stats, the window and the failed requests.
func drive(h *Harness, wf string, rate float64, s load.Settings, create *load.Recorder) (st load.Stats, w0, w1 time.Time, failed int64) {
	var errs atomic.Int64
	w0 = time.Now().Add(s.Warmup)
	st = load.Open(h.t.Context(), rate, s.Warmup+s.Duration, 512, func(at time.Time) {
		code, _, err := h.Do("POST", "/api/v1/workflows/"+wf+"/runs", map[string]any{"input": payload}, nil)
		if err != nil || code != http.StatusCreated {
			errs.Add(1)
			return
		}
		if create != nil && !at.Before(w0) {
			create.Add(time.Since(at))
		}
	})
	return st, w0, w0.Add(s.Duration), errs.Load()
}

// percentiles runs a query returning (count, percentile_disc(ARRAY[.5,.95,.99,1]) of a value in
// ms) and stores them as <prefix>_n and <prefix>_{p50,p95,p99,max}_ms. percentile_disc is the
// nearest-rank quantile, as load.Recorder computes it.
func percentiles(t *testing.T, h *Harness, prefix, sql string, extra []any, args ...any) map[string]float64 {
	t.Helper()
	var n int64
	var q []float64
	if err := h.DB.QueryRow(t.Context(), sql, args...).Scan(append([]any{&n, &q}, extra...)...); err != nil {
		t.Fatalf("%s: %v", prefix, err)
	}
	out := map[string]float64{prefix + "_n": float64(n)}
	for i, name := range []string{"p50", "p95", "p99", "max"} {
		if i < len(q) {
			out[prefix+"_"+name+"_ms"] = float64(int64(q[i]*100)) / 100
		}
	}
	return out
}

const quantiles = `percentile_disc(ARRAY[0.5, 0.95, 0.99, 1.0]) WITHIN GROUP (ORDER BY %s)`

// dispatch is READY→RUNNING for tasks that became ready in [w0, w1): each task's task.ready
// event to its task.started event. Both rows are written by Postgres in the transactions that
// make the transitions, so one clock times both. A task that has not started when this runs (the
// slowest ones when the cluster falls behind) counts with its wait so far, up to Postgres's now(),
// rather than dropping out; dispatch_unstarted says how many there were.
//
// One set-based statement (a hash join on task_id): workflow_events has no task_id index, so a
// per-row lookup scans the table once per READY event, which took over an hour at L1b's size.
func dispatch(t *testing.T, h *Harness, w0, w1 time.Time) map[string]float64 {
	t.Helper()
	var unstarted int64
	m := percentiles(t, h, "dispatch", `WITH r AS (
			SELECT id, task_id, created_at FROM workflow_events
			WHERE event_type = 'task.ready' AND created_at >= $1 AND created_at < $2
		), d AS (
			SELECT min(s.created_at) AS started, r.created_at AS ready FROM r
			LEFT JOIN workflow_events s ON s.task_id = r.task_id AND s.event_type = 'task.started' AND s.created_at >= r.created_at
			GROUP BY r.id, r.created_at
		)
		SELECT count(*), `+fmt.Sprintf(quantiles, `extract(epoch FROM coalesce(started, now()) - ready)::float8 * 1000`)+`,
			count(*) FILTER (WHERE started IS NULL) FROM d`, []any{&unstarted}, w0, w1)
	m["dispatch_unstarted"] = float64(unstarted)
	return m
}

// succeeded is the attempts that succeeded in [w0, w1).
func succeeded(h *Harness, w0, w1 time.Time) int {
	return h.count(`SELECT count(*) FROM task_attempts WHERE status = 'SUCCEEDED' AND finished_at >= $1 AND finished_at < $2`, w0, w1)
}

func merged(ms ...map[string]float64) map[string]float64 {
	out := map[string]float64{}
	for _, m := range ms {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// L1a — §6.1 "Task scheduling latency (READY→RUNNING), p95, 4 workers idle < 250 ms": a light
// load (1 run/s, 10 tasks/s) on 4 workers with 4 slots each, so no task waits for a slot.
func TestLoad_L1a_DispatchLatencyIdleWorkers(t *testing.T) {
	reps(t, "L1a", "Dispatch latency (READY→RUNNING), 4 idle workers, 10-task DAG at 1 run/s", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			h := benchHarness(t)
			h.StartAPI()
			h.StartScheduler()
			for i := 1; i <= 4; i++ {
				h.StartWorker(fmt.Sprintf("worker-%d", i), benchCapacity)
			}
			wf := h.CreateWorkflow(dag10("bench-l1a"))
			st, w0, w1, failed := drive(h, wf, 1, s, nil)
			m := dispatch(t, h, w0, w1)
			return result(map[string]any{"workers": 4, "capacity": benchCapacity, "runs_per_s": 1, "tasks_per_run": 10, "input_bytes": 1024}, m, st, failed)
		})
}

// L1b — §6.1 "Sustained task throughput, trivial no-op tasks, 8 workers ≥ 200 tasks/s": 30 runs/s
// (300 tasks/s offered, above the target) on 8 workers; throughput is the attempts that finished
// inside the measured window per second; tasks_waiting_end and runs_unfinished_end show whether
// the system kept up.
func TestLoad_L1b_Throughput(t *testing.T) {
	const rate = 30
	reps(t, "L1b", "Throughput, 8 workers × 4 slots, 10-task noop DAG offered at 30 runs/s (300 tasks/s)", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			h := benchHarness(t)
			api, sched, ws := h.StartAll(8, benchCapacity)
			wf := h.CreateWorkflow(dag10("bench-l1b"))
			var create load.Recorder
			done := profiles(t, s, "L1b", time.Now().Add(s.Warmup), api, sched, ws[0])
			st, w0, w1, failed := drive(h, wf, rate, s, &create)
			// The backlog when the load stops, read before anything slower lets it drain.
			end := map[string]float64{
				"tasks_waiting_end":   float64(h.count(`SELECT count(*) FROM workflow_tasks WHERE status IN ('PENDING', 'READY', 'QUEUED')`)),
				"runs_unfinished_end": float64(h.count(`SELECT count(*) FROM workflow_runs WHERE status IN ('CREATED', 'RUNNING')`)),
			}
			done()
			m := merged(end, dispatch(t, h, w0, w1), create.Summary("create_run"), map[string]float64{
				"tasks_per_s": load.Rate(succeeded(h, w0, w1), s.Duration), "tasks_offered_per_s": rate * 10,
				"runs_per_s": load.Rate(h.count(`SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED' AND completed_at >= $1 AND completed_at < $2`, w0, w1), s.Duration),
			})
			return result(map[string]any{"workers": 8, "capacity": benchCapacity, "runs_per_s": rate, "tasks_per_run": 10, "input_bytes": 1024}, m, st, failed)
		})
}

// fakeWorkers runs n in-process workers with one slot each: FlowForge's own worker runtime and
// gRPC client with only the noop handler, so 100 of them fit in one process (09.03 L2).
func fakeWorkers(t *testing.T, h *Harness, n int) {
	t.Helper()
	reg := handlers.NewRegistry()
	if err := reg.Register(handlers.Noop{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() }) // registered first: workers started before a failed Dial stop too; runs before the harness stops the API (cleanups run last-in first)
	for i := range n {
		conn, err := runtime.Dial(h.apiGRPC, h.workerKey, nil)
		if err != nil {
			t.Fatal(err)
		}
		w := runtime.New(runtime.Config{ID: fmt.Sprintf("fake-%03d", i+1), Queues: []string{"default"}, Capacity: 1,
			Version: "bench", Heartbeat: 5 * time.Second, ShutdownGrace: 2 * time.Second},
			runtime.Deps{Client: workerv1.NewWorkerServiceClient(conn), Registry: reg, Clock: clock.Real{},
				Logger: slog.New(slog.DiscardHandler), Rand: rand.New(rand.NewPCG(uint64(i), 1))}) //nolint:gosec // G404: backoff jitter
		wg.Go(func() {
			_ = w.Run(ctx) // ends when the test cancels it
			_ = conn.Close()
		})
	}
	testutil.WaitFor(t, func() bool {
		return h.count(`SELECT count(*) FROM worker_observations WHERE status = 'ACTIVE' AND worker_id LIKE 'fake-%'`) == n
	}, time.Minute)
}

// L2 — worker scale: 10, 50 and 100 single-slot workers polling while 10 runs/s (100 tasks/s)
// flow; what grows with the worker count is the polling and heartbeat load on the API and
// Postgres (00D §C).
func TestLoad_L2_WorkerScale(t *testing.T) {
	const rate = 10
	reps(t, "L2", "Worker scale: 10/50/100 single-slot workers, 10-task DAG at 10 runs/s",
		[]map[string]any{{"workers": 10}, {"workers": 50}, {"workers": 100}},
		func(t *testing.T, s load.Settings, v map[string]any) load.Run {
			h := benchHarness(t)
			h.StartAPI()
			h.StartScheduler()
			fakeWorkers(t, h, v["workers"].(int))
			wf := h.CreateWorkflow(dag10("bench-l2"))
			st, w0, w1, failed := drive(h, wf, rate, s, nil)
			m := merged(dispatch(t, h, w0, w1), map[string]float64{"tasks_per_s": load.Rate(succeeded(h, w0, w1), s.Duration)})
			return result(map[string]any{"workers": v["workers"], "capacity": 1, "runs_per_s": rate, "tasks_per_run": 10}, m, st, failed)
		})
}

// L3 — API latency at fixed arrival rates: create-run at 50/s and GET /runs/{id} at 200/s at
// once, measured by the client from each request's intended start.
func TestLoad_L3_APILatency(t *testing.T) {
	const createRate, readRate = 50, 200
	reps(t, "L3", "API latency: create-run at 50/s and get-run at 200/s concurrently", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			h := benchHarness(t)
			h.StartAll(2, benchCapacity)
			wf := h.CreateWorkflow(map[string]any{"name": "bench-l3", "on_failure": "fail", "tasks": []map[string]any{{"id": "only", "type": "noop"}}})
			var ids []string
			for range 100 {
				ids = append(ids, h.StartRun(wf, payload).ID)
			}
			var reads load.Recorder
			var readErrs atomic.Int64
			w0 := time.Now().Add(s.Warmup)
			var rst load.Stats
			var wg sync.WaitGroup
			wg.Go(func() {
				var i atomic.Int64
				rst = load.Open(t.Context(), readRate, s.Warmup+s.Duration, 512, func(at time.Time) {
					code, _, err := h.Do("GET", "/api/v1/runs/"+ids[int(i.Add(1))%len(ids)], nil, nil)
					if err != nil || code != http.StatusOK {
						readErrs.Add(1)
						return
					}
					if !at.Before(w0) {
						reads.Add(time.Since(at))
					}
				})
			})
			var create load.Recorder
			st, _, _, failed := drive(h, wf, createRate, s, &create)
			wg.Wait()
			m := merged(create.Summary("create_run"), reads.Summary("get_run"), map[string]float64{
				"get_offered_per_s": rst.Offered, "get_achieved_per_s": rst.Achieved,
			})
			r := result(map[string]any{"create_per_s": createRate, "get_per_s": readRate, "workers": 2, "input_bytes": 1024}, m, st, failed+readErrs.Load())
			if err := rst.Check(); err != nil {
				r.Valid, r.Notes = false, strings.TrimPrefix(r.Notes+"; get-run "+err.Error(), "; ")
			}
			return r
		})
}

// clockOffset is Postgres's clock minus this host's, read at the midpoint of the fastest of five
// round trips; its error is at most half that round trip, also returned. Postgres runs in Docker's
// VM, whose clock can drift from the host's.
func clockOffset(t *testing.T, h *Harness) (offset, rtt time.Duration) {
	t.Helper()
	rtt = time.Hour
	for range 5 {
		var db time.Time
		t0 := time.Now()
		if err := h.DB.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&db); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(t0); d < rtt {
			rtt, offset = d, db.Sub(t0.Add(d/2).Round(0)) // Round(0): wall clock, as db has
		}
	}
	return offset, rtt
}

// L4 — outbox→Kafka lag: the 10-task DAG at 10 runs/s with the scheduler's relay publishing to
// a real broker; lag is each outbox row's published_at - created_at. created_at is Postgres's
// clock (DEFAULT now()) but published_at is the scheduler's, on this host (the relay's
// MarkPublished), so the lag is corrected by clockOffset; clock_offset_error_ms bounds what remains.
func TestLoad_L4_OutboxLag(t *testing.T) {
	const rate = 10
	reps(t, "L4", "Outbox→Kafka publish lag, 10-task DAG at 10 runs/s", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			k := startKafka(t)
			h := benchHarness(t)
			h.SchedulerEnv = map[string]string{"FF_EVENT_PUBLISHER": "kafka", "FF_KAFKA_BROKERS": strings.Join(k.Brokers, ",")}
			h.StartAll(4, benchCapacity)
			wf := h.CreateWorkflow(dag10("bench-l4"))
			st, w0, w1, failed := drive(h, wf, rate, s, nil)
			window := `FROM outbox WHERE created_at >= $1 AND created_at < $2`
			testutil.Eventually(func() bool { return h.count(`SELECT count(*) `+window+` AND published_at IS NULL`, w0, w1) == 0 }, time.Minute, time.Second)
			off, rtt := clockOffset(t, h)
			m := merged(percentiles(t, h, "outbox_lag", `SELECT count(*), `+fmt.Sprintf(quantiles, `extract(epoch FROM published_at - created_at)::float8 * 1000 + $3`)+` `+window, nil, w0, w1, load.Ms(off)),
				map[string]float64{"unpublished_after_1m": float64(h.count(`SELECT count(*) `+window+` AND published_at IS NULL`, w0, w1)),
					"clock_offset_ms": load.Ms(off), "clock_offset_error_ms": load.Ms(rtt / 2)})
			m["events_per_s"] = load.Rate(int(m["outbox_lag_n"]), s.Duration)
			return result(map[string]any{"runs_per_s": rate, "tasks_per_run": 10, "workers": 4}, m, st, failed)
		})
}

// WL — §6.1 "Worker-loss detection → reassignment ≤ lease TTL (default 15 s) + 2 scheduler
// ticks": the worker running a long task is killed (SIGKILL); the time is from the kill to the
// task's next attempt starting on the other worker, both read from Postgres's clock.
func TestLoad_WL_WorkerLossReassignment(t *testing.T) {
	reps(t, "WL", "Worker loss: SIGKILL of the worker running a task → its next attempt starts elsewhere", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			h := benchHarness(t)
			_, _, ws := h.StartAll(2, benchCapacity)
			wf := h.CreateWorkflow(map[string]any{"name": "bench-wl", "on_failure": "fail", "tasks": []map[string]any{
				{"id": "long", "type": "sleep", "config": map[string]any{"duration_ms": 120000},
					"retry": map[string]any{"max_attempts": 3, "strategy": "fixed", "initial_delay_ms": 100, "max_delay_ms": 100}},
			}})
			var rec load.Recorder
			for range s.Trials {
				r := h.StartRun(wf, nil)
				first := h.WaitAttempt(r.ID, "long", time.Minute, running(""))
				var victim *Proc
				for _, w := range ws {
					if w.Name == first.WorkerID {
						victim = w
					}
				}
				h.Kill(victim)
				var killed time.Time
				if err := h.DB.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&killed); err != nil {
					t.Fatal(err)
				}
				next := h.WaitAttempt(r.ID, "long", time.Minute, func(a Attempt) bool { return a.AttemptNumber > first.AttemptNumber && a.Status == "RUNNING" })
				rec.Add(next.StartedAt.Sub(killed))
				h.MustDo("POST", "/api/v1/runs/"+r.ID+"/cancel", nil, nil, http.StatusOK)
				h.Restart(victim)
			}
			m := rec.Summary("reassign")
			m["target_ms"] = 16000 // lease TTL 15 s + 2 ticks of 500 ms
			return load.Run{Params: map[string]any{"lease_ttl_s": 15, "tick_ms": 500, "heartbeat_s": 5, "retry_delay_ms": 100, "trials": s.Trials}, Metrics: m, Valid: true}
		})
}
