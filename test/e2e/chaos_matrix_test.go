//go:build e2e && chaos

package e2e

// The degraded-behavior matrix (master spec §6.2, NFR-REL-01; task 09.04): one test per row not
// already proven by an earlier suite. docs/testing/fault-report.md maps every row to its test.

import (
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/test/chaos"
	"github.com/daishakpatel/flowforge/test/chaos/invariants"
)

// postRun posts a run of wf and returns the response status and Retry-After header.
func (h *Harness) postRun(wf string) (int, string) {
	req, err := http.NewRequestWithContext(h.t.Context(), http.MethodPost, h.APIURL+"/api/v1/workflows/"+wf+"/runs", nil)
	if err != nil {
		return 0, ""
	}
	req.Header.Set("Authorization", "Bearer "+h.AdminKey)
	resp, err := h.http.Do(req)
	if err != nil {
		return 0, ""
	}
	_ = resp.Body.Close()
	return resp.StatusCode, resp.Header.Get("Retry-After")
}

// pgProxied points every process started from now on at Postgres through a proxy.
func (h *Harness) pgProxied() *testutil.Proxy {
	p, dsn := testutil.ProxyDSN(h.t, h.DSN)
	if h.Env == nil {
		h.Env = map[string]string{}
	}
	h.Env["FF_PG_DSN"] = dsn
	return p
}

// TestChaos_M1_PostgresDown: Postgres unreachable for 10 s under load.
func TestChaos_M1_PostgresDown(t *testing.T) {
	h := New(t)
	pg := h.pgProxied()
	_, sched, workers := h.StartAll(3, 4)
	wf := h.CreateWorkflow(fixture("soak"))
	var l *workload
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "M1", Level: "matrix", Fault: "Postgres (flowforge) unreachable for 10 s under load (every connection cut and refused)",
		Expected: "API /readyz 503; writes 503 with Retry-After; the scheduler makes no decisions and does not crash; " +
			"workers keep their attempts and retry reporting; after the heal every run succeeds and the invariants hold",
		Workload: func(tl *chaos.Timeline) error {
			l = h.startLoad(wf, 300*time.Millisecond)
			time.Sleep(3 * time.Second) //nolint:forbidigo // let work reach the workers
			tl.Note("%d runs started before the fault", l.started())
			return nil
		},
		Faults: []chaos.Fault{fault("postgres cut", pg.Cut, pg.Restore)},
		Hold:   2 * time.Second,
		During: func(tl *chaos.Timeline) error {
			if st := h.statusOf(h.APIURL+"/readyz", false); st != http.StatusServiceUnavailable {
				return fmt.Errorf("/readyz answered %d, want 503", st)
			}
			st, retry := h.postRun(wf)
			if st != http.StatusServiceUnavailable || retry == "" {
				return fmt.Errorf("POST run answered %d with Retry-After %q, want 503 with Retry-After", st, retry)
			}
			time.Sleep(8 * time.Second) //nolint:forbidigo // the rest of the outage
			if !sched.Running() || slices.ContainsFunc(workers, func(p *Proc) bool { return !p.Running() }) {
				return fmt.Errorf("a process exited during the outage")
			}
			tl.Note("readyz 503; POST run 503 with Retry-After %ss; scheduler and workers kept running through 10 s", retry)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			tl.Note("all %d runs succeeded (%d posts refused during the outage); %d attempts abandoned and retried",
				len(ids), l.refused.Load(), h.count(`SELECT count(*) FROM task_attempts WHERE status = 'ABANDONED'`))
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}

// TestChaos_M2_PostgresSlow: 50 ms added to every Postgres round trip of every service.
func TestChaos_M2_PostgresSlow(t *testing.T) {
	h := New(t)
	pg := h.pgProxied()
	h.StartAll(3, 4)
	wf := h.CreateWorkflow(fixture("soak"))
	var l *workload
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "M2", Level: "matrix", Fault: "50 ms added to every chunk between every service and Postgres for 20 s under load",
		Expected: "the system stays ready and keeps completing tasks, more slowly; nothing is abandoned; every run succeeds once healed; invariants hold",
		Workload: func(*chaos.Timeline) error { l = h.startLoad(wf, 500*time.Millisecond); return nil },
		Faults:   []chaos.Fault{fault("postgres latency 50 ms", func() { pg.SetLatency(50 * time.Millisecond) }, func() { pg.SetLatency(0) })},
		Hold:     5 * time.Second,
		During: func(tl *chaos.Timeline) error {
			if st := h.statusOf(h.APIURL+"/readyz", false); st != http.StatusOK {
				return fmt.Errorf("/readyz answered %d under latency, want 200", st)
			}
			// Progress is counted in tasks: at 100 ms or more per round trip the scheduler, which
			// decides runs one after another (09.03's profile), finishes few 6-task runs in 15 s.
			const succeeded = `SELECT count(*) FROM task_attempts WHERE status = 'SUCCEEDED'`
			done0 := h.count(succeeded)
			time.Sleep(15 * time.Second) //nolint:forbidigo // the rest of the slow period
			done := h.count(succeeded) - done0
			if done == 0 {
				return fmt.Errorf("no task completed in 15 s of latency")
			}
			if st := h.statusOf(h.APIURL+"/readyz", false); st != http.StatusOK {
				return fmt.Errorf("/readyz answered %d after 15 s of latency, want 200", st)
			}
			tl.Note("ready throughout; %d tasks completed during 15 s of latency", done)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			if n := h.count(`SELECT count(*) FROM task_attempts WHERE status = 'ABANDONED'`); n != 0 {
				return fmt.Errorf("%d attempts abandoned under latency", n)
			}
			tl.Note("all %d runs succeeded; none abandoned", len(ids))
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}

// raftLeader returns the Raft node reporting flowforge_raft_is_leader 1.
func (h *Harness) raftLeader() *Proc {
	h.t.Helper()
	var lead *Proc
	testutil.WaitFor(h.t, func() bool {
		for _, p := range h.Raft {
			if p.Running() && gauge(h.t, p, "flowforge_raft_is_leader") == 1 {
				lead = p
				return true
			}
		}
		return false
	}, 30*time.Second)
	return lead
}

// raftCluster starts the Raft-mode deployment the combined scenarios share.
func (h *Harness) raftCluster(schedulers, workers int) (*Proc, []*Proc, []*Proc) {
	api := h.StartAPI()
	scheds := h.StartSchedulers(schedulers)
	ws := make([]*Proc, 0, workers)
	for i := range workers {
		ws = append(ws, h.StartWorker(fmt.Sprintf("worker-%d", i+1), 4))
	}
	h.WaitLeader("", 30*time.Second)
	return api, scheds, ws
}

// TestChaos_M6_RaftNodeLoss: the Raft leader's process is killed under load, then restarted.
func TestChaos_M6_RaftNodeLoss(t *testing.T) {
	h := NewRaft(t)
	_, scheds, _ := h.raftCluster(2, 3)
	wf := h.CreateWorkflow(fixture("soak"))
	sampler := h.sampleLeaders(scheds)
	settle := time.Now()
	var l *workload
	var lead *Proc
	var n0 int
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "M6", Level: "matrix", Fault: "SIGKILL of the Raft leader node under load; restarted 15 s later",
		Expected: "no user-visible effect beyond failover latency: runs keep being accepted and completing; at most one scheduler leader; every run succeeds; invariants hold",
		Workload: func(*chaos.Timeline) error {
			l = h.startLoad(wf, 400*time.Millisecond)
			time.Sleep(3 * time.Second) //nolint:forbidigo // load in flight
			lead = h.raftLeader()
			return nil
		},
		Faults: []chaos.Fault{fault("raft leader killed", func() { n0 = l.started(); h.Kill(lead) }, func() { h.Restart(lead) })},
		Hold:   time.Second,
		During: func(tl *chaos.Timeline) error {
			time.Sleep(14 * time.Second) //nolint:forbidigo // the rest of the node's absence
			l.mu.Lock()
			after := slices.Clone(l.ids[n0:])
			l.mu.Unlock()
			if len(after) == 0 {
				return fmt.Errorf("no run accepted while %s was down", lead.Name)
			}
			if err := h.runsSucceed(after[:1], time.Minute); err != nil {
				return fmt.Errorf("a run started after the kill: %w", err)
			}
			tl.Note("%s killed; %d runs accepted meanwhile, the first succeeded with the node still down", lead.Name, len(after))
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			tl.Note("all %d runs succeeded", len(ids))
			if err := sampler.unique(tl, settle); err != nil {
				return err
			}
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}

// TestChaos_M8_AllSchedulersDown: the only scheduler stops for 10 s under load.
func TestChaos_M8_AllSchedulersDown(t *testing.T) {
	h := New(t)
	_, sched, _ := h.StartAll(3, 4)
	wf := h.CreateWorkflow(fixture("soak"))
	var l *workload
	var n0 int
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "M8", Level: "matrix", Fault: "every scheduler stopped (SIGTERM) for 10 s under load",
		Expected: "the API still accepts runs; nothing new is scheduled (their tasks stay PENDING) while running attempts finish; " +
			"once a scheduler returns every run succeeds; invariants hold",
		Workload: func(*chaos.Timeline) error {
			l = h.startLoad(wf, 400*time.Millisecond)
			time.Sleep(3 * time.Second) //nolint:forbidigo // load in flight
			return nil
		},
		Faults: []chaos.Fault{fault("schedulers stopped", func() { h.Stop(sched); n0 = l.started() }, func() { h.Restart(sched) })},
		Hold:   10 * time.Second,
		During: func(tl *chaos.Timeline) error {
			l.mu.Lock()
			after := slices.Clone(l.ids[n0:])
			l.mu.Unlock()
			if len(after) == 0 || l.refused.Load() != 0 {
				return fmt.Errorf("%d runs accepted and %d refused without schedulers, want some accepted and none refused", len(after), l.refused.Load())
			}
			if n := h.count(`SELECT count(*) FROM workflow_tasks WHERE run_id = ANY($1) AND status <> 'PENDING'`, after); n != 0 {
				return fmt.Errorf("%d tasks of runs created without a scheduler moved past PENDING", n)
			}
			tl.Note("%d runs accepted without a scheduler; all their tasks stayed PENDING", len(after))
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			tl.Note("all %d runs succeeded after the scheduler returned", len(ids))
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}

// TestChaos_M10_WorkerPartitionedFromAPI: a worker loses its network to the API mid-task; its
// task is reassigned, and its completion, sent once the network returns, is refused.
func TestChaos_M10_WorkerPartitionedFromAPI(t *testing.T) {
	h := New(t)
	h.StartAPI()
	h.StartScheduler()
	link := testutil.NewProxy(t, h.apiGRPC)
	h.WorkerEnv = map[string]string{"FF_API_GRPC_TARGET": link.Addr()}
	h.StartWorker("worker-1", 1)
	h.WorkerEnv = nil
	wf := h.CreateWorkflow(map[string]any{"name": "partition", "on_failure": "fail", "tasks": []map[string]any{{
		"id": "work", "type": "sleep", "timeout_seconds": 60, "config": map[string]any{"duration_ms": 8000},
		"retry": map[string]any{"max_attempts": 3, "strategy": "fixed", "initial_delay_ms": 100, "max_delay_ms": 100},
	}}})
	var r Run
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "M10", Level: "matrix", Fault: "worker-1's connection to the API cut (dropped and refused) mid-task for 12 s",
		Expected: "the lease expires and the task is reassigned to worker-2; worker-1's attempt is never accepted as SUCCEEDED (its late report refused, or never sent once it saw the lease lost); " +
			"exactly one accepted success (I1, I3)",
		Workload: func(*chaos.Timeline) error {
			r = h.StartRun(wf, nil)
			h.WaitAttempt(r.ID, "work", 30*time.Second, running("worker-1"))
			h.StartWorker("worker-2", 1)
			return nil
		},
		Faults: []chaos.Fault{fault("worker-1 cut from the API", link.Cut, link.Restore)},
		Hold:   time.Second,
		During: func(tl *chaos.Timeline) error {
			a := h.WaitAttempt(r.ID, "work", 30*time.Second, running("worker-2"))
			time.Sleep(10 * time.Second) //nolint:forbidigo // worker-1's sleep ends while it is cut off
			tl.Note("attempt %d reassigned to worker-2 while worker-1 was cut off", a.AttemptNumber)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			if got := h.WaitRun(r.ID, runTimeout).Status; got != "SUCCEEDED" {
				return fmt.Errorf("run %s, want SUCCEEDED", got)
			}
			time.Sleep(3 * time.Second) //nolint:forbidigo // worker-1's report retries land after the heal
			atts := h.Attempts(h.Task(r.ID, "work").ID)
			i := slices.IndexFunc(atts, func(a Attempt) bool { return a.WorkerID == "worker-1" })
			if i < 0 {
				return fmt.Errorf("no attempt by worker-1 among %d", len(atts))
			}
			first := atts[i]
			if first.Status == "SUCCEEDED" {
				return fmt.Errorf("worker-1's stale completion was accepted")
			}
			tl.Note("worker-1's attempt ended %s; its late completion refused; run SUCCEEDED once", first.Status)
			return h.invariantsHold(invariants.Options{})
		},
		Within: 2 * time.Minute,
	}))
}

// aiWorkflow fails its work task and investigates it; the run's policy is needs_attention.
func aiWorkflow(name string) map[string]any {
	return map[string]any{"name": name, "on_failure": "needs_attention", "tasks": []map[string]any{
		{"id": "work", "type": "fail", "config": map[string]any{"code": "BOOM", "retryable": false, "message": "work failed"},
			"retry": map[string]any{"max_attempts": 1}},
		{"id": "investigate", "type": "AI_INVESTIGATION", "depends_on": []string{"work"}, "run_if": "on_failure", "timeout_seconds": 30,
			"config": map[string]any{"question": "Why did work fail?"},
			"retry":  map[string]any{"max_attempts": 3, "strategy": "fixed", "initial_delay_ms": 200, "max_delay_ms": 200}},
	}}
}

// TestChaos_M11_AIServiceDown: the AI service is unreachable.
func TestChaos_M11_AIServiceDown(t *testing.T) {
	h := New(t)
	h.WorkerEnv = map[string]string{"FF_AI_URL": "http://127.0.0.1:1", "FF_AI_TOKEN": fakeAIToken}
	h.StartAll(2, 2)
	ai := h.CreateWorkflow(aiWorkflow("ai-down"))
	core := h.CreateWorkflow(fixture("soak"))
	var l *workload
	var r Run
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "M11", Level: "matrix", Fault: "the AI service unreachable (connection refused) while a failed run is investigated",
		Expected: "AI_INVESTIGATION attempts fail retryably (AI_UNAVAILABLE) up to the retry policy; the run ends NEEDS_ATTENTION " +
			"(workflow policy); other workflows are unaffected; invariants hold",
		Workload: func(*chaos.Timeline) error { l = h.startLoad(core, 500*time.Millisecond); return nil },
		Faults:   []chaos.Fault{fault("AI service down", func() {}, func() {})}, // configured unreachable from the start
		During: func(tl *chaos.Timeline) error {
			r = h.StartRun(ai, nil)
			if got := h.WaitRun(r.ID, time.Minute).Status; got != "NEEDS_ATTENTION" {
				return fmt.Errorf("run %s, want NEEDS_ATTENTION", got)
			}
			atts := h.Attempts(h.Task(r.ID, "investigate").ID)
			for _, a := range atts {
				if a.ErrorCode == nil || *a.ErrorCode != "AI_UNAVAILABLE" {
					return fmt.Errorf("investigation attempt %d ended %s %v, want AI_UNAVAILABLE", a.AttemptNumber, a.Status, a.ErrorCode)
				}
			}
			if len(atts) != 3 {
				return fmt.Errorf("%d investigation attempts, want the policy's 3", len(atts))
			}
			tl.Note("3 investigation attempts failed AI_UNAVAILABLE (retryable); run NEEDS_ATTENTION")
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return fmt.Errorf("the core engine was affected: %w", err)
			}
			tl.Note("all %d unrelated runs succeeded meanwhile", len(ids))
			return h.invariantsHold(invariants.Options{})
		},
	}))
}

// failingAI is an AI service whose model provider fails: it accepts investigations and reports
// them failed (the 06.05 graph's outcome when the provider errors past its retries).
type failingAI struct{}

func (f *failingAI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/ai/v1/investigations":
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"pending"}`))
	case r.Method == http.MethodGet:
		_, _ = w.Write([]byte(`{"status":"failed","result":{"status":"failed","summary":"model provider unavailable after retries"}}`))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// TestChaos_M12_AIProviderFailure: the AI service is up but its model provider fails.
func TestChaos_M12_AIProviderFailure(t *testing.T) {
	h := New(t)
	srv := httptestServer(t, &failingAI{})
	h.WorkerEnv = map[string]string{"FF_AI_URL": srv, "FF_AI_TOKEN": fakeAIToken}
	h.StartAll(2, 2)
	ai := h.CreateWorkflow(aiWorkflow("ai-provider"))
	var r Run
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "M12", Level: "matrix", Fault: "the AI model provider fails (mock): every investigation ends failed",
		Expected: "the AI task fails once, not retryable (AI_INVESTIGATION_FAILED, with the provider's summary); the run ends " +
			"NEEDS_ATTENTION; no approval is fabricated; invariants hold",
		Faults: []chaos.Fault{fault("model provider failing", func() {}, func() {})},
		During: func(tl *chaos.Timeline) error {
			r = h.StartRun(ai, nil)
			if got := h.WaitRun(r.ID, time.Minute).Status; got != "NEEDS_ATTENTION" {
				return fmt.Errorf("run %s, want NEEDS_ATTENTION", got)
			}
			atts := h.Attempts(h.Task(r.ID, "investigate").ID)
			if len(atts) != 1 || atts[0].ErrorCode == nil || *atts[0].ErrorCode != "AI_INVESTIGATION_FAILED" {
				return fmt.Errorf("investigation attempts %s, want one AI_INVESTIGATION_FAILED", jsonOf(atts))
			}
			if n := h.count(`SELECT count(*) FROM approval_requests WHERE run_id = $1`, r.ID); n != 0 {
				return fmt.Errorf("%d approvals created from a failed investigation", n)
			}
			tl.Note("one attempt failed AI_INVESTIGATION_FAILED (not retried); run NEEDS_ATTENTION; no approvals")
			return nil
		},
		Verify: func(*chaos.Timeline) error { return h.invariantsHold(invariants.Options{}) },
	}))
}
