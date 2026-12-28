//go:build e2e && chaos

package e2e

// Combined chaos scenarios (task 09.04 §C1–C5): several faults, or one fault at a sensitive
// moment, under load, with the invariants I1–I7 checked afterwards.

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/test/chaos"
	"github.com/daishakpatel/flowforge/test/chaos/invariants"
)

// TestChaos_CB1_RollingRestartUnderLoad restarts every process once, one at a time, under load.
func TestChaos_CB1_RollingRestartUnderLoad(t *testing.T) {
	h := NewRaft(t)
	api, scheds, workers := h.raftCluster(2, 3)
	wf := h.CreateWorkflow(fixture("soak"))
	sampler := h.sampleLeaders(scheds)
	settle := time.Now()
	var l *workload
	order := append(append(append([]*Proc{api}, scheds...), workers...), h.Raft...)
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "CB1", Level: "combined", Fault: fmt.Sprintf("rolling restart (SIGTERM, then start) of all %d processes, one at a time, under load", len(order)),
		Expected: "work continues throughout (posts may be refused while the API restarts; the refusals are counted); at most one scheduler leader; every run accepted succeeds; invariants hold",
		Workload: func(*chaos.Timeline) error { l = h.startLoad(wf, 400*time.Millisecond); return nil },
		Faults:   []chaos.Fault{fault("rolling restart", func() {}, func() {})},
		During: func(tl *chaos.Timeline) error {
			for _, p := range order {
				h.Stop(p)
				h.Restart(p)
				time.Sleep(3 * time.Second) //nolint:forbidigo // let the restarted process rejoin before the next
				tl.Note("%s restarted", p.Name)
			}
			h.WaitLeader("", 30*time.Second)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			tl.Note("all %d runs succeeded; %d posts refused (the API's restart)", len(ids), l.refused.Load())
			if err := sampler.unique(tl, settle); err != nil {
				return err
			}
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}

// kafkaRaft starts the Raft deployment with the schedulers publishing to brokers.
func (h *Harness) kafkaRaft(brokers string, schedulers, workers int) (*Proc, []*Proc, []*Proc) {
	h.SchedulerEnv = map[string]string{"FF_EVENT_PUBLISHER": "kafka", "FF_KAFKA_BROKERS": brokers}
	return h.raftCluster(schedulers, workers)
}

// TestChaos_CB2_LeaderKilledDuringPublish kills the publishing leader scheduler three times while
// the relay drains a backlog.
func TestChaos_CB2_LeaderKilledDuringPublish(t *testing.T) {
	k := startKafka(t)
	h := NewRaft(t)
	_, scheds, _ := h.kafkaRaft(strings.Join(k.Brokers, ","), 2, 3)
	wf := h.CreateWorkflow(fixture("soak"))
	sampler := h.sampleLeaders(scheds)
	settle := time.Now()
	var l *workload
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "CB2", Level: "combined", Fault: "the leader scheduler (which runs the outbox relay) SIGKILLed 3 times, 8 s apart, while it publishes under load",
		Expected: "the standby takes over the relay; every outbox row is published at least once (I4) with matching event ids; " +
			"at most one leader; every run succeeds; invariants hold",
		Workload: func(*chaos.Timeline) error {
			l = h.startLoad(wf, 300*time.Millisecond)
			time.Sleep(4 * time.Second) //nolint:forbidigo // a backlog to publish
			return nil
		},
		Faults: []chaos.Fault{fault("leader kills", func() {}, func() {})},
		During: func(tl *chaos.Timeline) error {
			for i := range 3 {
				lead := named(scheds, h.WaitLeader("", 30*time.Second))
				h.Kill(lead)
				tl.Note("kill %d: %s (outbox backlog %d)", i+1, lead.Name, h.count(`SELECT count(*) FROM outbox WHERE published_at IS NULL`))
				h.Restart(lead)
				time.Sleep(8 * time.Second) //nolint:forbidigo // the standby takes over and publishes
			}
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			if err := h.published(2 * time.Minute); err != nil {
				return err
			}
			for _, id := range ids {
				assertPublished(h, k, id, false)
			}
			tl.Note("all %d runs succeeded and every event reached Kafka", len(ids))
			return sampler.unique(tl, settle)
		},
		Within: chaosRunTimeout,
	}))
}

// TestChaos_CB3_WorkerKilledWhileKafkaDown kills a worker mid-task while the event bus is
// unreachable, then restores the bus.
func TestChaos_CB3_WorkerKilledWhileKafkaDown(t *testing.T) {
	k := startKafka(t)
	h := New(t)
	h.SchedulerEnv = map[string]string{"FF_EVENT_PUBLISHER": "kafka", "FF_KAFKA_BROKERS": "127.0.0.1:1"}
	h.StartAPI()
	sched := h.StartScheduler()
	w1 := h.StartWorker("worker-1", 1)
	wf := h.CreateWorkflow(map[string]any{"name": "kafka-down", "on_failure": "fail", "tasks": []map[string]any{{
		"id": "work", "type": "sleep", "timeout_seconds": 60, "config": map[string]any{"duration_ms": 6000},
		"retry": map[string]any{"max_attempts": 3, "strategy": "fixed", "initial_delay_ms": 100, "max_delay_ms": 100},
	}}})
	var r Run
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "CB3", Level: "combined", Fault: "Kafka unreachable for the whole run; worker-1 SIGKILLed mid-task; Kafka restored afterwards",
		Expected: "the task is reassigned to worker-2 and the run succeeds with Kafka down; events wait in the outbox; " +
			"once Kafka returns every event is published; exactly one success; invariants hold",
		Workload: func(*chaos.Timeline) error {
			r = h.StartRun(wf, nil)
			h.WaitAttempt(r.ID, "work", 30*time.Second, running("worker-1"))
			h.StartWorker("worker-2", 1)
			return nil
		},
		Faults: []chaos.Fault{fault("worker-1 killed while Kafka is down",
			func() { h.Kill(w1) },
			func() {
				h.Stop(sched)
				sched.env = append(sched.env, "FF_KAFKA_BROKERS="+strings.Join(k.Brokers, ",")) // the last value wins
				h.Restart(sched)
			})},
		During: func(tl *chaos.Timeline) error {
			if got := h.WaitRun(r.ID, 2*time.Minute).Status; got != "SUCCEEDED" {
				return fmt.Errorf("run %s with Kafka down, want SUCCEEDED", got)
			}
			backlog := h.count(`SELECT count(*) FROM outbox WHERE published_at IS NULL`)
			if backlog == 0 {
				return fmt.Errorf("the outbox is empty with Kafka unreachable")
			}
			tl.Note("reassigned and SUCCEEDED with Kafka down; %d events waiting in the outbox", backlog)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			if err := h.published(time.Minute); err != nil {
				return err
			}
			assertPublished(h, k, r.ID, false)
			tl.Note("every event published once Kafka returned")
			return nil
		},
		Within: 2 * time.Minute,
	}))
}

// TestChaos_CB4_QuorumLossDuringCompletionBurst loses Raft quorum while many tasks complete.
func TestChaos_CB4_QuorumLossDuringCompletionBurst(t *testing.T) {
	h := NewRaft(t)
	_, scheds, _ := h.raftCluster(2, 4)
	wf := h.CreateWorkflow(map[string]any{"name": "burst", "on_failure": "fail", "tasks": []map[string]any{
		{"id": "long", "type": "sleep", "config": map[string]any{"duration_ms": 6000}},
		{"id": "next", "type": "echo", "depends_on": []string{"long"}},
	}})
	sampler := h.sampleLeaders(scheds)
	settle := time.Now()
	var ids []string
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "CB4", Level: "combined", Fault: "two of three Raft nodes SIGKILLed while 12 tasks are about to complete together; restarted 15 s later",
		Expected: "running attempts finish and all 12 completions are accepted; once the leader's lease lapsed nothing new is " +
			"scheduled without quorum; once quorum returns every run succeeds; at most one leader; invariants hold",
		Workload: func(*chaos.Timeline) error {
			for range 12 {
				ids = append(ids, h.StartRun(wf, nil).ID)
			}
			for _, id := range ids {
				h.WaitAttempt(id, "long", 30*time.Second, running(""))
			}
			return nil
		},
		Faults: []chaos.Fault{fault("quorum lost", func() { h.Kill(h.Raft[1]); h.Kill(h.Raft[2]) },
			func() { h.Restart(h.Raft[1]); h.Restart(h.Raft[2]) })},
		Hold: 15 * time.Second,
		During: func(tl *chaos.Timeline) error {
			// Completions go through the API to Postgres, not Raft: the 6 s tasks finished within the 15 s hold.
			done := h.count(`SELECT count(*) FROM task_attempts a JOIN workflow_tasks t ON t.id = a.task_id
				WHERE t.run_id = ANY($1) AND t.task_key = 'long' AND a.status = 'SUCCEEDED'`, ids)
			if done != 12 {
				return fmt.Errorf("%d of 12 completions accepted without quorum, want all", done)
			}
			// Only the scheduler marks a task READY; its lease (10 s) lapsed within the hold, so the
			// successors that left PENDING must not grow while quorum is still lost.
			scheduled := func() int {
				return h.count(`SELECT count(*) FROM workflow_tasks WHERE run_id = ANY($1) AND task_key = 'next' AND status <> 'PENDING'`, ids)
			}
			before := scheduled()
			time.Sleep(3 * time.Second) //nolint:forbidigo // a window in which nothing may be scheduled
			if after := scheduled(); after != before {
				return fmt.Errorf("%d successors scheduled without quorum (%d before, %d after 3 s)", after-before, before, after)
			}
			tl.Note("without quorum: all 12 completions accepted; %d successors scheduled before the lease lapsed, none after", before)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			if err := h.runsSucceed(ids, chaosRunTimeout); err != nil {
				return err
			}
			tl.Note("all 12 runs succeeded after quorum returned")
			if err := sampler.unique(tl, settle); err != nil {
				return err
			}
			return h.invariantsHold(invariants.Options{})
		},
		Within: chaosRunTimeout,
	}))
}

// soakDuration is FF_CHAOS_SOAK (default 5m; the nightly job sets 30m).
func soakDuration(t *testing.T) time.Duration {
	v := os.Getenv("FF_CHAOS_SOAK")
	if v == "" {
		return 5 * time.Minute
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		t.Fatalf("FF_CHAOS_SOAK: %v", err)
	}
	return d
}

// soakSeed is FF_CHAOS_SEED, or a new seed logged so a failing soak can be replayed.
func soakSeed() uint64 {
	if v, err := strconv.ParseUint(os.Getenv("FF_CHAOS_SEED"), 10, 64); err == nil {
		return v
	}
	return uint64(time.Now().UnixNano()) //nolint:gosec // a test seed
}

// TestChaos_CB5_RandomFaultSoak injects one random single fault at a time for FF_CHAOS_SOAK.
func TestChaos_CB5_RandomFaultSoak(t *testing.T) {
	h := NewRaft(t)
	api, scheds, workers := h.raftCluster(2, 3)
	wf := h.CreateWorkflow(fixture("soak"))
	sampler := h.sampleLeaders(scheds)
	settle := time.Now()
	seed := soakSeed()
	rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // a reproducible test schedule
	type step struct {
		name string
		do   func()
	}
	bounce := func(p *Proc, hold time.Duration) func() {
		return func() { h.Kill(p); time.Sleep(hold); h.Restart(p) } //nolint:forbidigo // the fault's hold
	}
	pick := func() step {
		switch rng.IntN(5) {
		case 0:
			w := workers[rng.IntN(len(workers))]
			return step{"kill " + w.Name, bounce(w, 2*time.Second)}
		case 1:
			s := named(scheds, h.WaitLeader("", 30*time.Second))
			return step{"kill leader " + s.Name, bounce(s, 2*time.Second)}
		case 2:
			n := h.Raft[rng.IntN(len(h.Raft))]
			return step{"kill " + n.Name, bounce(n, 5*time.Second)}
		case 3:
			return step{"pause postgres 3s", func() { h.PausePostgres(3 * time.Second) }}
		default:
			return step{"restart " + api.Name, func() { h.Stop(api); h.Restart(api) }}
		}
	}
	var l *workload
	var faults int
	chaos.Run(t, h.scenario(chaos.Scenario{
		ID: "CB5", Level: "soak", Fault: fmt.Sprintf("random single faults (worker, leader scheduler, Raft node, Postgres pause, API restart) every 10–20 s for %s; seed %d", soakDuration(t), seed),
		Expected: "after every fault the system recovers; at most one scheduler leader throughout (I7, sampled every 200 ms); " +
			"every run succeeds; invariants hold",
		Workload: func(*chaos.Timeline) error { l = h.startLoad(wf, 500*time.Millisecond); return nil },
		Faults:   []chaos.Fault{fault("random faults", func() {}, func() {})},
		During: func(tl *chaos.Timeline) error {
			end := time.Now().Add(soakDuration(t))
			for time.Now().Before(end) {
				s := pick()
				s.do()
				faults++
				tl.Note("%s", s.name)
				time.Sleep(time.Duration(10+rng.IntN(11)) * time.Second) //nolint:forbidigo // the gap between faults
			}
			h.WaitLeader("", 30*time.Second)
			return nil
		},
		Verify: func(tl *chaos.Timeline) error {
			ids := l.halt()
			if err := h.runsSucceed(ids, 5*time.Minute); err != nil {
				return err
			}
			tl.Note("%d faults; all %d runs succeeded; %d posts refused (API restarts, Postgres pauses)", faults, len(ids), l.refused.Load())
			if err := sampler.unique(tl, settle); err != nil {
				return err
			}
			return h.invariantsHold(invariants.Options{})
		},
		Within: 5 * time.Minute,
	}))
}
