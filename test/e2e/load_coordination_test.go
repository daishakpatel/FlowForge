//go:build e2e && load

package e2e

// The 09.03 load scenarios for coordination and the AI service: L6a Raft latency and
// throughput, L6b Raft leader failover, L7 scheduler leader failover and L8 AI investigation
// latency in mock mode. The three flowforge-raft nodes run as processes with their Bolt stores
// on disk (fsync on), as shipped.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/client/coordination"
	"github.com/daishakpatel/flowforge/test/load"
)

// raftClient is a client of the harness's Raft cluster. One attempt per call when single, so a
// failover is timed by the prober's own 50 ms retries, not the client's backoff.
func raftClient(t *testing.T, h *Harness, single bool) *coordination.Client {
	t.Helper()
	cfg := coordination.Config{Endpoints: strings.Split(h.raftEndpoints, ",")}
	if single {
		cfg.MaxAttempts, cfg.Timeout = 1, 500*time.Millisecond
	}
	c, err := coordination.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// raftLeader is the node whose flowforge_raft_is_leader is 1, or nil.
func raftLeader(h *Harness) *Proc {
	for _, p := range h.Raft {
		if !p.Running() {
			continue
		}
		resp, err := http.Get("http://" + p.httpAddr + "/metrics") //nolint:gosec,noctx // the harness's own node
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		lead := false
		for sc.Scan() {
			lead = lead || sc.Text() == "flowforge_raft_is_leader 1"
		}
		_ = resp.Body.Close()
		if lead {
			return p
		}
	}
	return nil
}

// L6a — §6.1 "Raft write latency p99 (3 nodes, fsync on) < 50 ms at 200 writes/s": puts and
// linearizable gets offered at 200/s each (the target), and at 25/s each (inside the capacity the
// write-throughput part measures). A call that fails, typically by passing its 10 s deadline in a
// queue the cluster cannot drain, counts with the time it took to fail: overload shows as latency,
// not as missing samples. Then 64 closed-loop writers for 30 s give the write throughput. Values
// are 256 bytes over 1,000 keys.
func TestLoad_L6a_RaftLatencyAndThroughput(t *testing.T) {
	const writers = 64
	reps(t, "L6a", "Raft: put and linearizable-get latency at 200/s and 25/s each, then closed-loop write throughput",
		[]map[string]any{{"write_per_s": 200}, {"write_per_s": 25}},
		func(t *testing.T, s load.Settings, v map[string]any) load.Run {
			rate := float64(v["write_per_s"].(int))
			h := NewRaftEnv(t, benchEnv())
			c := raftClient(t, h, false)
			value := bytes.Repeat([]byte("v"), 256)
			key := func(i int64) string { return fmt.Sprintf("bench/k%04d", i%1000) }
			for i := range int64(1000) { // every read finds a key
				if _, err := c.Put(t.Context(), key(i), value); err != nil {
					t.Fatal(err)
				}
			}
			w0 := time.Now().Add(s.Warmup)
			var writes, reads load.Recorder
			var werr, rerr, n atomic.Int64
			var once sync.Once
			call := func(rec *load.Recorder, errs *atomic.Int64, op string, at time.Time, err error) {
				if err != nil {
					errs.Add(1)
					once.Do(func() { t.Logf("first failed %s: %v", op, err) })
				}
				if !at.Before(w0) {
					rec.Add(time.Since(at)) // a failure counts with the time it took
				}
			}
			const inFlight = 4096 // above rate × the client's 10 s deadline, so a queue never slows the schedule
			var rst load.Stats
			var wg sync.WaitGroup
			wg.Go(func() {
				rst = load.Open(t.Context(), rate, s.Warmup+s.Duration, inFlight, func(at time.Time) {
					_, err := c.Get(t.Context(), key(n.Add(7)))
					call(&reads, &rerr, "get", at, err)
				})
			})
			wst := load.Open(t.Context(), rate, s.Warmup+s.Duration, inFlight, func(at time.Time) {
				_, err := c.Put(t.Context(), key(n.Add(1)), value)
				call(&writes, &werr, "put", at, err)
			})
			wg.Wait()
			tput := min(30*time.Second, s.Duration)
			var ops atomic.Int64
			ctx, cancel := context.WithTimeout(t.Context(), tput)
			for range writers {
				wg.Go(func() {
					for ctx.Err() == nil {
						if _, err := c.Put(ctx, key(n.Add(1)), value); err == nil {
							ops.Add(1)
						}
					}
				})
			}
			wg.Wait()
			cancel()
			m := merged(writes.Summary("write"), reads.Summary("read"), map[string]float64{
				"offered_per_s": wst.Offered, "achieved_per_s": wst.Achieved, "read_offered_per_s": rst.Offered, "read_achieved_per_s": rst.Achieved,
				"generator_max_lag_ms": load.Ms(max(wst.MaxLag, rst.MaxLag)),
				"write_errors":         float64(werr.Load()), "read_errors": float64(rerr.Load()),
				"throughput_writes_per_s": load.Rate(int(ops.Load()), tput), "throughput_writers": writers,
			})
			r := load.Run{Params: map[string]any{"nodes": 3, "fsync": true, "value_bytes": 256, "keys": 1000, "write_per_s": v["write_per_s"], "read_per_s": v["write_per_s"], "client_timeout_s": 10},
				Metrics: m, Valid: true}
			var notes []string
			for name, st := range map[string]load.Stats{"puts": wst, "gets": rst} {
				if err := st.Check(); err != nil {
					r.Valid, notes = false, append(notes, name+" "+err.Error())
				}
			}
			if werr.Load()+rerr.Load() > 0 { // part of the measurement: counted in the latencies above
				notes = append(notes, fmt.Sprintf("%d puts and %d gets failed (counted with their time to fail)", werr.Load(), rerr.Load()))
			}
			r.Notes = strings.Join(notes, "; ")
			return r
		})
}

// L6b — §6.1 "Raft leader failover (kill → client writes succeed) ≤ 3 s (election timeout 1 s,
// heartbeat 100 ms defaults)": SIGKILL of the leader's process, then a write every 50 ms until
// one commits; the killed node restarts before the next trial.
func TestLoad_L6b_RaftFailover(t *testing.T) {
	reps(t, "L6b", "Raft leader failover: SIGKILL the leader → the first committed write", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			h := NewRaftEnv(t, benchEnv())
			c := raftClient(t, h, true)
			var rec load.Recorder
			for trial := range s.Trials {
				var lead *Proc
				testutil.WaitFor(t, func() bool { lead = raftLeader(h); return lead != nil }, 30*time.Second)
				h.Kill(lead)
				killed := time.Now()
				for {
					if _, err := c.Put(t.Context(), "bench/failover", fmt.Appendf(nil, "%d", trial)); err == nil {
						break
					}
					if time.Since(killed) > time.Minute {
						t.Fatalf("trial %d: no write committed within a minute of killing %s", trial, lead.Name)
					}
					time.Sleep(50 * time.Millisecond)
				}
				rec.Add(time.Since(killed))
				h.Restart(lead) // ready once it knows a leader again
			}
			m := rec.Summary("failover")
			m["target_ms"] = 3000
			return load.Run{Params: map[string]any{"nodes": 3, "election_timeout_ms": 1000, "heartbeat_ms": 100, "trials": s.Trials}, Metrics: m, Valid: true}
		})
}

// L7 — §6.1 "Scheduler leader failover (kill → new leader scheduling) ≤ 10 s", with the shipped
// leader lease (FF_LEADER_TTL 10 s, renewed every 3 s; the e2e suite uses 6 s/2 s): SIGKILL of the
// leading scheduler of three, until another holds the leader key and has fenced its epoch in
// Postgres (it schedules from then on).
func TestLoad_L7_SchedulerFailover(t *testing.T) {
	reps(t, "L7", "Scheduler leader failover: SIGKILL the leader of 3 → a new leader's epoch is fenced", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			env := benchEnv()
			env["FF_LEADER_TTL"], env["FF_LEADER_RENEW"] = "10s", "3s"
			h := NewRaftEnv(t, env)
			h.StartAPI()
			scheds := h.StartSchedulers(3)
			h.StartWorker("worker-1", benchCapacity)
			var rec load.Recorder
			for range s.Trials {
				h.waitOneLeader(scheds)
				lead := h.WaitLeader("", time.Minute)
				i := slices.IndexFunc(scheds, func(p *Proc) bool { return p.Name == lead })
				h.Kill(scheds[i])
				killed := time.Now()
				h.WaitLeader(lead, time.Minute)
				rec.Add(time.Since(killed))
				h.Restart(scheds[i]) // back as a standby
			}
			m := rec.Summary("failover")
			m["target_ms"] = 10000
			return load.Run{Params: map[string]any{"schedulers": 3, "leader_ttl_s": 10, "leader_renew_s": 3, "trials": s.Trials}, Metrics: m, Valid: true}
		})
}

// L8 — §6.1 "AI investigation (mock LLM) < 5 s": the real AI service (services/aiops, mock mode)
// investigates a failed run, one investigation after another; the time is from the POST to a
// finished status, polled every 50 ms. Needs FF_E2E_AI_SERVICE=1 and uv, like the AI e2e tests.
func TestLoad_L8_AIInvestigationLatency(t *testing.T) {
	reps(t, "L8", "AI investigation latency, mock mode, one at a time against a failed run", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			python := aiServicePython(t)
			h := benchHarness(t)
			h.StartAPI()
			h.StartScheduler()
			ai := h.startAIService(python)
			h.StartWorker("worker-1", benchCapacity)
			r := h.StartRun(h.CreateWorkflow(map[string]any{"name": "bench-l8", "on_failure": "fail", "tasks": []map[string]any{
				{"id": "broken", "type": "fail", "retry": map[string]any{"max_attempts": 1}},
			}}), nil)
			h.WaitRun(r.ID, time.Minute, "FAILED")
			base := "http://" + ai.httpAddr + "/ai/v1/investigations"
			call := func(method, url string, body, out any) error {
				var rd *bytes.Reader
				if body != nil {
					b, _ := json.Marshal(body)
					rd = bytes.NewReader(b)
				} else {
					rd = bytes.NewReader(nil)
				}
				req, err := http.NewRequestWithContext(t.Context(), method, url, rd)
				if err != nil {
					return err
				}
				req.Header.Set("Authorization", "Bearer "+aiServiceKey)
				req.Header.Set("Content-Type", "application/json")
				resp, err := h.http.Do(req)
				if err != nil {
					return err
				}
				defer func() { _ = resp.Body.Close() }()
				if resp.StatusCode >= 300 {
					return fmt.Errorf("%s %s: %d", method, url, resp.StatusCode)
				}
				return json.NewDecoder(resp.Body).Decode(out)
			}
			var rec load.Recorder
			var failed int
			for range s.Trials {
				var acc struct {
					ID string `json:"investigation_id"`
				}
				start := time.Now()
				if err := call("POST", base, map[string]any{"question": "Why did run " + r.ID + " fail?", "run_id": r.ID, "requested_by": "bench"}, &acc); err != nil {
					t.Fatal(err)
				}
				var view struct {
					Status string `json:"status"`
				}
				for !slices.Contains([]string{"completed", "insufficient_evidence", "failed"}, view.Status) {
					if time.Since(start) > 2*time.Minute {
						t.Fatalf("investigation %s still %q after 2 minutes", acc.ID, view.Status)
					}
					time.Sleep(50 * time.Millisecond)
					if err := call("GET", base+"/"+acc.ID, nil, &view); err != nil && !errors.Is(err, context.Canceled) {
						t.Logf("poll: %v", err)
					}
				}
				rec.Add(time.Since(start))
				if view.Status == "failed" {
					failed++
				}
			}
			m := rec.Summary("investigation")
			m["investigations_failed"], m["target_ms"] = float64(failed), 5000
			return load.Run{Params: map[string]any{"mode": "mock", "trials": s.Trials, "poll_ms": 50}, Metrics: m, Valid: failed == 0,
				Notes: map[bool]string{true: fmt.Sprintf("%d investigations ended failed", failed)}[failed > 0]}
		})
}
