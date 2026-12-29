# Chaos method: the system chaos suite

The system chaos suite (task 09.04, NFR-TEST-03, NFR-REL-01, NFR-REL-02) checks FlowForge as a whole while its dependencies fail. It demonstrates every row of the degraded-behavior matrix (master spec §6.2), runs combined failures and a random-fault soak, and SIGTERMs every service.

- **The consolidated matrix:** [`fault-report.md`](fault-report.md). Every row shows the fault, the behavior required while it lasts, the recovery, the scenarios that prove it, and what they observed. It is generated from [`fault-matrix.json`](fault-matrix.json) and the suites' results files.
- **This suite's scenarios:** [`chaos-report.md`](chaos-report.md), generated with its data file [`chaos-results.json`](chaos-results.json).
- **The earlier suites it aggregates:**
  - the Raft fault suite ([`fault-injection.md`](fault-injection.md), 04.08)
  - the streaming fault suite ([`streaming-fault-report.md`](streaming-fault-report.md), 05.10)
  - the workflow-engine gate ([`phase3-gate.md`](phase3-gate.md), 03.09)
  - the AI evaluation ([`ai-eval-report.md`](ai-eval-report.md), 06.07)

## Running it

```bash
make test-chaos                      # every scenario 3 times in a row, then chaos-report.md and fault-report.md (Docker)
make chaos-smoke                     # one run of the matrix rows and the SIGTERM tests
make chaos-soak FF_CHAOS_SOAK=30m    # the random-fault soak alone (FF_CHAOS_SEED replays a schedule)
go test -count=1 -tags=e2e,chaos -run TestChaos_M1_ -v ./test/e2e/   # one scenario (renders nothing)
make fault-report                    # re-render fault-report.md from the committed results
```

**When each runs:**
- **Nightly:** the full suite three times, plus the 30-minute soak (`nightly.yml`: `chaos`, `chaos-soak`).
- **Pull requests labelled `chaos`:** the 5-minute soak (`chaos.yml`).

## How a scenario works

Each scenario is a `chaos.Scenario` (`test/chaos`), run by `chaos.Run` in five steps:

1. **Workload:** start the load. Usually this posts runs of the `soak` workflow (6 tasks, 10 attempts each) at a steady pace. A refused post is counted, never fatal.
2. **Inject:** apply each fault.
3. **Hold and During:** keep the fault for its hold time, then check the behavior required while it lasts. For example, `/readyz` answers 503, or a run reaches `NEEDS_ATTENTION`.
4. **Heal:** undo every fault. This happens exactly once, even if the test fails, panics or stops mid-hold, through `sync.Once` and `t.Cleanup`, so a failure never poisons the next test.
5. **Verify:** check the recovery and the invariants. Time-to-recover is from the heal to Verify passing.

Every step writes a line to the scenario's timeline with its offset from the start. A failed scenario keeps its timeline, every process log and a JSON dump of the key tables in `$FF_CHAOS_ARTIFACTS/<test>/` (default `$TMPDIR/flowforge-chaos`). Each run appends one result to `FF_CHAOS_RESULTS` in the Raft suite's shape. `scripts/chaos` then folds the runs into the report; a scenario passes only if every run passed.

The scenarios live in `test/e2e/chaos_*_test.go`, behind the build tags `e2e && chaos`. They reuse the e2e harness: real binaries as subprocesses, Postgres and Kafka in Docker, and a three-node Raft cluster where needed. The disk-full scenario (X6) runs in-process in the Raft fault suite, because only there can a node's storage be made to fail.

## The faults and how they are injected

| Fault | How |
|---|---|
| Postgres down or slow | Every process connects through `testutil.Proxy`. `Cut` drops open connections and refuses new ones; `SetLatency` delays every chunk. |
| Worker ↔ API partition | One worker's gRPC target is a `testutil.Proxy`, which is then cut. |
| Process loss | SIGKILL, then restart (`h.Kill`, `h.Restart`). SIGSTOP freezes a process (`h.Pause`). Postgres is frozen with `docker pause`. |
| Kafka down | The scheduler's brokers point at a closed port, then it restarts with the real ones. This is how `TestKafkaOutageDoesNotAffectWorkflows` does it; pausing the shared broker would disturb other tests. |
| AI service down | Its URL is a closed port. A provider failure is a fake AI service that reports every investigation `failed`. |
| Disk full | The Raft node's storage `Save` returns ENOSPC (X6). |

The proxy replaces Toxiproxy (see the `00A` amendment for 09.04). It has no dependency and covers the two network faults the matrix needs.

## The invariants

`test/chaos/invariants` holds pure checks over a snapshot of the database (`invariants.Load`). Its unit tests feed it synthetic violating data for each invariant.

| | Invariant | How it is checked |
|---|---|---|
| I1 | No task has two accepted SUCCEEDED attempts | per task, over `task_attempts` |
| I2 | Every terminal run's tasks agree with the DAG and `run_if` | a task ran only if its `run_if` held over its finished dependencies (a task a rerun kept is judged on what it ran after); a SUCCEEDED, FAILED or NEEDS_ATTENTION run has exactly the status its tasks and `on_failure` policy derive (00E §3.3–3.4, re-stated independently of the scheduler's code). Rerun replacements and AI investigations (which never handle a failure) follow 00E §3.4 |
| I3 | No attempt result accepted with a stale fencing token | an accepted attempt must have finished before any attempt with a newer token started |
| I4 | Every state change has its event, eventually published | every `workflow_events` row has an outbox row; after the heal every outbox row is published |
| I5 | Market aggregates equal the golden digest | the streaming suite's digest check (05.10) |
| I6 | Approvals execute at most once | one execution event per approval |
| I7 | At most one scheduler leader | the sum of `flowforge_scheduler_is_leader` over the schedulers, sampled every 200 ms from settle to the end |

Each scenario's verification also runs the e2e harness's own `AssertHealthy`, which checks the 03.04 invariants.

## Graceful shutdown

The SIGTERM tests (S1–S5) assert two things: the exit code is 0, and the time to exit stays within each service's bound.

| Service | Behavior | Bound |
|---|---|---|
| API | `/readyz` 503 at once while requests are still served for `FF_API_SHUTDOWN_DELAY`, then in-flight requests drain | 12 s with a 2 s delay |
| Leader scheduler | steps down and frees the leader key, so the standby leads without waiting out the TTL | the standby leads within 5 s |
| Worker, `drain` | finishes and reports its attempts within `FF_WORKER_SHUTDOWN_GRACE`, then deregisters | the grace |
| Worker, `abandon` | hands its attempts back at once (retryable `WORKER_SHUTDOWN`); another worker runs them | 5 s |
| Raft leader | transfers leadership before it stops | 15 s |

Two services are covered by their own packages' tests:
- **Processor:** drains and commits (`TestRun_SIGTERMUnderLoadDrainsAndCommits`).
- **AI service:** cancels investigations in flight, which stay `running` and resume at the next start (`test_a_shutdown_mid_investigation_leaves_it_running_for_the_next_start`).
