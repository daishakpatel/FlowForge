//go:build e2e && chaos

package e2e

// Graceful shutdown under SIGTERM (task 09.04 §S): each service drains within its bound and exits
// 0, and the system carries on. The processor (TestRun_SIGTERMUnderLoadDrainsAndCommits) and the AI
// service (test_a_shutdown_mid_investigation_leaves_it_running_for_the_next_start) have their own.

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/test/chaos"
	"github.com/daishakpatel/flowforge/test/chaos/invariants"
)

// sleepWorkflow is one sleep task of d with three attempts.
func (h *Harness) sleepWorkflow(name string, d time.Duration) string {
	return h.CreateWorkflow(map[string]any{"name": name, "on_failure": "fail", "tasks": []map[string]any{{
		"id": "work", "type": "sleep", "timeout_seconds": 60, "config": map[string]any{"duration_ms": d.Milliseconds()},
		"retry": map[string]any{"max_attempts": 3, "strategy": "fixed", "initial_delay_ms": 100, "max_delay_ms": 100},
	}}})
}

// exited0 checks a SIGTERM's outcome: exit 0 within limit.
func exited0(name string, took time.Duration, code int, err error, limit time.Duration) error {
	if err != nil {
		return err
	}
	if code != 0 || took > limit {
		return fmt.Errorf("%s exited %d after %s on SIGTERM, want 0 within %s", name, code, took.Round(time.Millisecond), limit)
	}
	return nil
}

// TestChaos_S1_APIStopsReadinessFirst: with FF_API_SHUTDOWN_DELAY, /readyz fails while requests
// are still served, then the API drains and exits 0.
func TestChaos_S1_APIStopsReadinessFirst(t *testing.T) {
	h := New(t)
	h.Env = map[string]string{"FF_API_SHUTDOWN_DELAY": "2s"}
	api := h.StartAPI()
	h.Env = nil
	h.StartScheduler()
	h.StartWorker("worker-1", 2)
	wf := h.sleepWorkflow("api-term", 500*time.Millisecond)
	var r Run
	type exit struct {
		took time.Duration
		code int
		err  error
	}
	exited := make(chan exit, 1)
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "S1", Level: "shutdown", Fault: "SIGTERM to the API (FF_API_SHUTDOWN_DELAY=2s) with a run in flight",
		Expected: "/readyz answers 503 at once while /healthz and the REST API still serve; the API exits 0 within delay + drain; " +
			"after a restart the run succeeds",
		Workload: func(*chaos.Timeline) error { r = h.StartRun(wf, nil); return nil },
		Faults: []chaos.Fault{{Name: "SIGTERM api",
			Inject: func() error {
				go func() { took, code, err := h.sigterm(api, 15*time.Second); exited <- exit{took, code, err} }()
				return nil
			},
			Heal: func() error {
				testutil.WaitFor(t, func() bool { return !api.Running() }, 20*time.Second)
				h.Restart(api)
				return nil
			}}},
		During: func(tl *chaos.Timeline) error {
			var ready int
			testutil.WaitFor(t, func() bool {
				ready = h.statusOf(h.APIURL+"/readyz", false)
				return ready == http.StatusServiceUnavailable
			}, time.Second)
			live := h.statusOf(h.APIURL+"/healthz", false)
			rest := h.statusOf(h.APIURL+"/api/v1/runs/"+r.ID, true)
			if live != http.StatusOK || rest != http.StatusOK {
				return fmt.Errorf("while draining /healthz answered %d and GET run %d, want 200 and 200", live, rest)
			}
			e := <-exited
			if err := exited0("api", e.took, e.code, e.err, 12*time.Second); err != nil {
				return err
			}
			tl.Note("readyz 503 while healthz and the REST API answered 200; exited 0 after %s", e.took.Round(time.Millisecond))
			return nil
		},
		Verify: func(*chaos.Timeline) error {
			if got := h.WaitRun(r.ID, runTimeout).Status; got != "SUCCEEDED" {
				return fmt.Errorf("run %s, want SUCCEEDED", got)
			}
			return h.invariantsHold(invariants.Options{})
		},
	}))
}

// TestChaos_S2_LeaderSchedulerHandsOver: SIGTERM to the leader scheduler releases the leader key,
// so the standby takes over well inside the key's TTL.
func TestChaos_S2_LeaderSchedulerHandsOver(t *testing.T) {
	h := NewRaft(t)
	_, scheds, _ := h.raftCluster(2, 2)
	wf := h.CreateWorkflow(fixture("soak"))
	sampler := h.sampleLeaders(scheds)
	settle := time.Now()
	var l *workload
	var lead *Proc
	var start time.Time
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "S2", Level: "shutdown", Fault: "SIGTERM to the leader scheduler under load",
		Expected: "it steps down and frees the leader key, exits 0; the standby leads within 5 s (no TTL wait); every run succeeds; invariants hold",
		Workload: func(*chaos.Timeline) error {
			l = h.startLoad(wf, 500*time.Millisecond)
			time.Sleep(2 * time.Second) //nolint:forbidigo // load in flight
			lead = named(scheds, h.WaitLeader("", 30*time.Second))
			return nil
		},
		Faults: []chaos.Fault{{Name: "SIGTERM leader scheduler",
			Inject: func() error {
				start = time.Now()
				took, code, err := h.sigterm(lead, 30*time.Second)
				return exited0(lead.Name, took, code, err, 30*time.Second)
			},
			Heal: func() error { h.Restart(lead); return nil }}},
		During: func(tl *chaos.Timeline) error {
			next := h.WaitLeader(lead.Name, 10*time.Second)
			if took := time.Since(start); took > 5*time.Second {
				return fmt.Errorf("%s took over %s after the SIGTERM, want under 5 s", next, took.Round(time.Millisecond))
			}
			tl.Note("%s exited 0; %s leads %s after the SIGTERM", lead.Name, next, time.Since(start).Round(time.Millisecond))
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			if err := sampler.unique(tl, settle); err != nil {
				return err
			}
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}

// TestChaos_S3_WorkerDrains: SIGTERM to a worker mid-task (policy drain) lets the attempt finish.
func TestChaos_S3_WorkerDrains(t *testing.T) {
	h := New(t)
	h.StartAPI()
	h.StartScheduler()
	h.WorkerEnv = map[string]string{"FF_WORKER_SHUTDOWN_GRACE": "10s"} // the harness's 2 s would race the task's end
	w := h.StartWorker("worker-1", 1)
	h.WorkerEnv = nil
	wf := h.sleepWorkflow("drain", 3*time.Second)
	var r Run
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "S3", Level: "shutdown", Fault: "SIGTERM to the only worker 1 s into a 3 s task (FF_WORKER_SHUTDOWN_POLICY=drain, the default; 10 s grace)",
		Expected: "the worker finishes and reports the attempt, deregisters and exits 0; one attempt, SUCCEEDED",
		Workload: func(*chaos.Timeline) error {
			r = h.StartRun(wf, nil)
			h.WaitAttempt(r.ID, "work", 30*time.Second, running("worker-1"))
			time.Sleep(time.Second) //nolint:forbidigo // mid-task
			return nil
		},
		Faults: []chaos.Fault{{Name: "SIGTERM worker-1",
			Inject: func() error {
				took, code, err := h.sigterm(w, 30*time.Second)
				return exited0(w.Name, took, code, err, 30*time.Second)
			},
			Heal: func() error { return nil }}},
		Verify: func(tl *chaos.Timeline) error {
			if got := h.WaitRun(r.ID, runTimeout).Status; got != "SUCCEEDED" {
				return fmt.Errorf("run %s, want SUCCEEDED", got)
			}
			if atts := h.Attempts(h.Task(r.ID, "work").ID); len(atts) != 1 {
				return fmt.Errorf("%d attempts, want the one drained attempt", len(atts))
			}
			tl.Note("the attempt finished during the drain; one attempt, SUCCEEDED")
			return h.invariantsHold(invariants.Options{})
		},
	}))
}

// TestChaos_S4_WorkerAbandons: with FF_WORKER_SHUTDOWN_POLICY=abandon the worker hands its
// attempt back at once and another worker runs it.
func TestChaos_S4_WorkerAbandons(t *testing.T) {
	h := New(t)
	h.StartAPI()
	h.StartScheduler()
	h.WorkerEnv = map[string]string{"FF_WORKER_SHUTDOWN_POLICY": "abandon"}
	w := h.StartWorker("worker-1", 1)
	h.WorkerEnv = nil
	wf := h.sleepWorkflow("abandon", 20*time.Second)
	var r Run
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "S4", Level: "shutdown", Fault: "SIGTERM to worker-1 (FF_WORKER_SHUTDOWN_POLICY=abandon) 1 s into a 20 s task",
		Expected: "worker-1 exits 0 within 5 s; its attempt ends retryable WORKER_SHUTDOWN; worker-2 runs it to SUCCEEDED; invariants hold",
		Workload: func(*chaos.Timeline) error {
			r = h.StartRun(wf, nil)
			h.WaitAttempt(r.ID, "work", 30*time.Second, running("worker-1"))
			h.StartWorker("worker-2", 1)
			time.Sleep(time.Second) //nolint:forbidigo // mid-task
			return nil
		},
		Faults: []chaos.Fault{{Name: "SIGTERM worker-1",
			Inject: func() error {
				took, code, err := h.sigterm(w, 30*time.Second)
				return exited0(w.Name, took, code, err, 5*time.Second)
			},
			Heal: func() error { return nil }}},
		Verify: func(tl *chaos.Timeline) error {
			if got := h.WaitRun(r.ID, runTimeout).Status; got != "SUCCEEDED" {
				return fmt.Errorf("run %s, want SUCCEEDED", got)
			}
			first := h.Attempts(h.Task(r.ID, "work").ID)[0]
			if first.WorkerID != "worker-1" || first.ErrorCode == nil || *first.ErrorCode != "WORKER_SHUTDOWN" {
				return fmt.Errorf("first attempt %s, want worker-1's ending WORKER_SHUTDOWN", jsonOf(first))
			}
			tl.Note("worker-1's attempt ended %s WORKER_SHUTDOWN; worker-2 ran it to SUCCEEDED", first.Status)
			return h.invariantsHold(invariants.Options{})
		},
		Within: 2 * time.Minute,
	}))
}

// TestChaos_S5_RaftLeaderTransfers: SIGTERM to the Raft leader transfers leadership first.
func TestChaos_S5_RaftLeaderTransfers(t *testing.T) {
	h := NewRaft(t)
	_, scheds, _ := h.raftCluster(2, 2)
	wf := h.CreateWorkflow(fixture("soak"))
	sampler := h.sampleLeaders(scheds)
	settle := time.Now()
	var l *workload
	var lead *Proc
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "S5", Level: "shutdown", Fault: "SIGTERM to the Raft leader node under load",
		Expected: "it transfers leadership to a follower, then exits 0; the cluster stays available; every run succeeds; invariants hold",
		Workload: func(*chaos.Timeline) error {
			l = h.startLoad(wf, 500*time.Millisecond)
			time.Sleep(2 * time.Second) //nolint:forbidigo // load in flight
			lead = h.raftLeader()
			return nil
		},
		Faults: []chaos.Fault{{Name: "SIGTERM raft leader",
			Inject: func() error {
				took, code, err := h.sigterm(lead, 30*time.Second)
				return exited0(lead.Name, took, code, err, 15*time.Second)
			},
			Heal: func() error { h.Restart(lead); return nil }}},
		During: func(tl *chaos.Timeline) error {
			next := h.raftLeader()
			if v := h.Cluster(); v.Raft == nil || !v.Raft.Available {
				return fmt.Errorf("the Raft cluster is unavailable after the leader's SIGTERM")
			}
			tl.Note("%s exited 0; %s leads; the cluster stayed available", lead.Name, next.Name)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			if err := sampler.unique(tl, settle); err != nil {
				return err
			}
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}
