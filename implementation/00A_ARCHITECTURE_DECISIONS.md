# 00A — Architecture Decision Records

Status of all ADRs below: **Accepted** (2026-11-02). Agents MUST NOT silently deviate; a deviation requires (1) a note in the task completion report, (2) an ADR amendment appended here under "Amendments", and (3) updating `00E`/spec if contracts change.

Format: Context → Decision → Alternatives considered → Consequences.

---

## ADR-001 — Go core, single Go module, monorepo
**Context.** Components are tightly coupled by contracts (proto, schemas, DDL) and the project is reviewed as one system.
**Decision.** One repository, one `go.mod`; Python service and React app live in subdirectories with their own toolchains. Services are separate binaries under `cmd/`; shared code under `internal/` and (sparingly) `pkg/`.
**Alternatives.** Multi-repo (contract drift, painful for agents); Go workspaces with many modules (overhead without benefit).
**Consequences.** Atomic cross-component changes; single CI; need strict package boundaries (enforced by `depguard` lint rules, task 01.01).

## ADR-002 — Use the etcd Raft library (`go.etcd.io/raft/v3`), own the state machine
**Context.** Writing Raft is a high-risk distraction; the value is in storage, FSM semantics, client semantics and failure testing. v1.0 named `go.etcd.io/etcd/raft/v3`; the library has since been published as a standalone module.
**Decision.** Use `go.etcd.io/raft/v3`. Task 04.02 verifies the module path/version via `go list -m`/pkg.go.dev and records it; if only the legacy path is resolvable, use it and note it. Documentation states plainly that the consensus algorithm is the library's.
**Alternatives.** From-scratch Raft (separate learning branch only); embed etcd server (weaker demonstration of depth).
**Consequences.** We must honor the Ready/Advance contract (persist entries+hard state → send messages → apply committed → Advance), implement `Storage`, transport, snapshots, and conf-state ourselves.

## ADR-003 — Authority split: Postgres owns state; Raft owns coordination; fencing guarantees safety
**Context.** Two durable systems invite divergence (v1.0 risk table).
**Decision.** Postgres is the single source of truth for definitions, runs, tasks, attempts. Raft stores only leader/epoch, worker liveness leases, fencing counters, cluster config. Correctness never relies on lease timing: (a) scheduler writes verify `cluster_state.epoch` (row-share lock) equals the leader's epoch; (b) worker results verify `task_attempts.fencing_token` and `status='RUNNING'` in the `UPDATE … WHERE`. Reconciliation rule: if Raft says a worker is lost, the leader marks its RUNNING attempts ABANDONED in Postgres; if Raft is unavailable nothing is reassigned.
**Alternatives.** Store task state in Raft (throughput and size problems); Postgres-only advisory locks for election (loses the Raft demonstration, and Postgres is a SPOF for liveness).
**Consequences.** Two-step recovery (observe in Raft → decide in Postgres) with clear idempotent transitions; a deposed leader cannot corrupt state.

## ADR-004 — Pull-based dispatch with Postgres `SKIP LOCKED` claims
**Context.** v1.0 had both "dispatcher" push and worker poll.
**Decision.** Workers long-poll `PollTask` (≤ 30 s). The API claims one `QUEUED` task matching the worker's advertised task types/queues with `SELECT … FOR UPDATE SKIP LOCKED`, inserts the attempt (assigning fencing token), sets RUNNING, all in one transaction (amended by 03.01: a poll claims up to `free_capacity` tasks; see "ADR-004 amendment — 03.01" below). The scheduler only moves tasks PENDING→READY→QUEUED and handles retry/timeouts/recovery; it never talks to workers.
**Alternatives.** Push dispatch (needs worker connectivity + delivery acks); Kafka-based dispatch (conflates data and control planes); Redis queue (extra source of truth).
**Consequences.** Simple horizontal scaling and natural backpressure; slight claim latency (mitigated by `LISTEN/NOTIFY` waking pollers). The API tier, not the scheduler, hosts the Worker gRPC service.

## ADR-005 — Deterministic Raft FSM; leader-evaluated lease expiry
**Context.** A replicated state machine that reads `time.Now()` diverges across replicas.
**Decision.** The receiving node stamps `ts_ms` into each command; the FSM computes `expires_at = ts + ttl` and never reads a clock. Expiry is *reported* by leader linearizable reads (`now` of the leader at ReadIndex completion) and *materialized* by leader-proposed `LeaseExpire(lease_id, ts)` commands. Clock skew only affects when a lease is *considered* expired, never FSM determinism; fencing covers safety (ADR-003).
**Alternatives.** Logical clocks/tick-counting (hard to tune, drifts under load); TTL via follower local timers (non-deterministic).
**Consequences.** Clients see consistent expiry judgments from the current leader; during leader change, expiry judgments may delay by ≤ election timeout.

## ADR-006 — KV API: CAS, small Txn, TTL leases, counters, ReadIndex reads
**Context.** Get/Put/Delete cannot build safe election/leases.
**Decision.** Implement per-key `version`, CAS, ≤ 8-op Txn, lease grant/keepalive/revoke, named monotonic counters, request-ID dedupe in the FSM, and linearizable reads via `ReadIndex` (default) with an explicit opt-in `SERIALIZABLE` stale read. Watch is **not** implemented (polling at ≤ 1 s is sufficient); list as optional.
**Alternatives.** Full etcd v3 API (scope creep); reads through the log (slow).
**Consequences.** Election and registry are ~100 lines of client code over CAS; read cost = one heartbeat round on the leader.

## ADR-007 — At-least-once execution + idempotency + fencing; never claim exactly-once
**Decision.** Each attempt has an ID, a monotonically increasing fencing token, and an idempotency key (`task_id:attempt_number`) given to handlers. Handlers with external effects MUST use the key. Docs and README state at-least-once semantics.
**Alternatives.** Two-phase commit with external systems (impractical).
**Consequences.** Market-data handlers are written idempotently (event-id dedupe, deterministic recompute).

## ADR-008 — Acyclic definitions; conditional edges and remediation rerun instead of loops
**Context.** v1.0 §9.2 drew Quality Check → AI → Retry → Quality Check, a cycle.
**Decision.** Definitions are strict DAGs. Branching uses `run_if` (`on_success|on_failure|always|expr`). Remediation (retry failed task, replay range) is a **rerun**: new task rows with `supersedes_task_id` pointing at originals; history is immutable. A run in `NEEDS_ATTENTION` resumes when a rerun executes.
**Alternatives.** Cyclic graphs with loop counters (breaks validation, termination proofs, UI); dynamic task generation in handlers (hidden control flow).
**Consequences.** Simple validation and visualisation; reruns appear as extra nodes in the UI chain.

## ADR-009 — Transactional outbox for event publication
**Decision.** State transitions insert `workflow_events` and `outbox` rows in the same transaction. A leader-gated relay publishes with franz-go (idempotent producer, `acks=all`), marks `published_at`, and may re-publish after crashes; `event_id` makes downstream dedupe trivial. SSE reads `workflow_events` directly (not Kafka) so the UI works without Kafka.
**Alternatives.** Dual write (loses events); CDC/Debezium (extra infra); publish-from-transition-code (not atomic).
**Consequences.** Event delivery is at-least-once, ordered per `run_id` key (topic partition by run).

## ADR-010 — Kafka via franz-go (KRaft); JSON envelopes with JSON Schema; no schema registry
**Decision.** `github.com/twmb/franz-go` (pure Go, no cgo) for producer/consumer/admin. Single-broker KRaft in Compose. JSON payloads validated against JSON Schemas stored in-repo; additive-only evolution within a version.
**Alternatives.** confluent-kafka-go (cgo, harder CI); Avro/Protobuf + registry (infra overhead for a demo; JSON aids debugging and AI evidence readability).
**Consequences.** Slightly larger messages; explicit schema validation code on both sides.

## ADR-011 — Stream correctness: persisted dedupe, recompute-from-ticks, commit-after-write
**Decision.** Ticks are inserted with `ON CONFLICT DO NOTHING` on `(event_id,event_time)`. For each affected `(symbol,window)` the processor *recomputes* the aggregate from stored ticks and upserts (`input_hash` stored). Offsets are committed only after the DB transaction commits. Late events within `allowed_lateness` simply trigger a recompute; later ones are not stored: they are counted (`flowforge_stream_late_events_total{disposition}` (`00E §11.1`)) and sent to the DLQ with `reason=late` (FR-KAFKA-09).
**Alternatives.** Incremental in-memory state (lost on crash; needs checkpointing = Flink territory); exactly-once Kafka transactions into a non-Kafka sink (not available).
**Consequences.** Slightly higher DB read cost per batch (bounded by distinct windows per batch); replay-safe by construction.

## ADR-012 — Processor is a long-running service; workflow tasks are bounded controllers
**Decision.** `marketdata-processor` runs continuously (own consumer group `md-live`). Tasks: `market-data-ingest` (generate/load events for a window and produce them, returns `{produced, window_start, window_end, partitions_high_watermarks}`), `market-data-process-window` (waits until the live group has consumed through the recorded offsets and the watermark passes `window_end + allowed_lateness`, or times out), `market-data-quality-check` (completeness/freshness assertions against Timescale). Backfill/replay tasks launch a bounded processor run in-process on a separate group `md-replay-<id>`.
**Alternatives.** Processor as a workflow task (loses streaming semantics); fully external orchestration (loses the story).
**Consequences.** Clear separation; the DAG demonstrates orchestration of a streaming system rather than pretending streaming is batch.

## ADR-013 — Two Postgres-family instances, three logical databases
**Decision.** `postgres` (image `pgvector/pgvector:pg16`) hosting `flowforge` and `aiops`; `timescaledb` (`timescale/timescaledb:latest-pg16` pinned by digest/tag at implementation time) hosting `marketdata`. No cross-database transactions or foreign keys.
**Alternatives.** One instance with all extensions (image coupling); separate vector DB (rejected per v1.0).
**Consequences.** Migrations in separate directories/tools per DB; connection pools sized separately.

## ADR-014 — Data access: pgx v5 + sqlc; migrations: goose
**Decision.** SQL-first with sqlc-generated typed queries (checked in; CI drift check). goose for forward-only SQL migrations (embedded via `embed`). No ORM.
**Alternatives.** GORM (hides locking semantics we must control); raw pgx everywhere (boilerplate).
**Consequences.** Locking and conditional updates are visible in SQL — important for fencing correctness.

## ADR-015 — AuthN/Z: hashed API keys, RBAC roles, service tokens, audit log
**Decision.** Opaque keys `ff_<id>_<secret>`; stored as SHA-256(salt‖secret); roles `viewer|operator|admin|worker|ai-readonly`. Worker and AI services use keys of service roles. All mutations audited. mTLS for Raft/gRPC arrives in hardening (task 09.01).
**Alternatives.** OIDC/JWT (appropriate for production, disproportionate here; documented as future work).
**Consequences.** Simple, testable; keys rotated by admin API.

## ADR-016 — AI boundary: read-only tools over FlowForge API; FlowForge owns approvals and execution
**Context.** v1.0 had the AI service reading Postgres directly, an approvals endpoint on the AI service, and a LangGraph `human_approval` pause — three overlapping owners.
**Decision.** AI tools call FlowForge's read-only internal API (service token `ai-readonly`), Prometheus HTTP API, and Kafka admin (lag) via FlowForge's internal API (single egress). The graph is bounded and **terminates** after emitting `proposals`; the node `human_approval` is renamed `emit_proposals`. FlowForge persists proposals as `approval_requests`, humans decide, FlowForge executes approved actions after re-validating them. No AI write tool exists.
**Alternatives.** Long-lived paused graph with checkpoint resume (stateful, hard to audit, fragile across deploys).
**Consequences.** Auditable, restart-safe; deviation from v1.0 wording is intentional and documented.

## ADR-017 — Frontend stack and contract generation
**Decision.** React + TypeScript (strict) + Vite; TanStack Query; React Flow for DAG; API client generated from OpenAPI (`openapi-typescript` + thin fetch wrapper); live updates via SSE. No global state library unless needed.
**Consequences.** Contract drift caught in CI; UI cannot call undocumented endpoints.

## ADR-018 — Observability stack: Prometheus + Grafana + OTel Collector + Jaeger; logs in `task_logs`
**Decision.** Metrics scraped directly by Prometheus; traces exported via OTLP to Collector → Jaeger; structured stdout logs; per-attempt task logs persisted in Postgres for UI and AI. No Loki/ELK.
**Alternatives.** Tempo/Loki (more components without added learning value here).
**Consequences.** AI log evidence comes from `task_logs` (bounded), not free-form infrastructure logs; documented limitation.

## ADR-019 — Testing approach: testcontainers, Porcupine, Toxiproxy, deterministic fakes
**Decision.** Integration tests use testcontainers-go; Raft histories are checked with Porcupine; network faults use Toxiproxy + `docker pause/kill`; in-process Raft transport has a fault-injecting wrapper (drop/delay/partition) for fast deterministic tests; time uses a fake `clock.Clock` in unit tests.
**Consequences.** CI needs Docker; fast unit suite remains Docker-free.

## ADR-020 — State machines as pure functions + conditional SQL
**Decision.** `internal/workflow/statemachine` exposes `CanTransition(from,to)` and event-producing pure functions; repositories apply transitions with `UPDATE … WHERE id=$1 AND status=$2 [AND version=$3]` and treat 0 rows as `INVALID_STATE`. No transition logic in handlers.
**Consequences.** Exhaustive matrix tests; races resolve in SQL.

## ADR-021 — Time and clock policy
**Decision.** All services run NTP-synced (documented); logic that compares times uses DB `now()` where a single clock is needed (retry `available_at`, deadlines) and the injected clock elsewhere. Raft leases tolerate skew via fencing (ADR-003/005). Workers never decide expiry by local clocks; they enforce deadlines locally *as a courtesy* but the server's decision is final.
**Consequences.** Fewer skew bugs; tests use fake clocks. The Raft FSM never reads a clock: the leader stamps each command with a timestamp and evaluates lease expiry at read time (ADR-005); a leader change can shift that clock base by the NTP skew, which lease TTLs (seconds) must dominate.

---

## Amendments
(Agents append here: `### ADR-0xx amendment — <task id> — <date>` with reason and impact.)

### ADR-013 / ADR-019 amendment — 01.02 — 2026-11-06
- **What:** five dev- and test-only environment variables added to `00E` §6. `FF_DEV_PG_PORT` and `FF_DEV_MD_PORT` override the Compose host ports (defaults stay 5432/5433). `FF_TEST_PG_DSN`, `FF_TEST_MD_DSN` and `FF_TEST_REQUIRE_DOCKER` configure `internal/testutil`; task 01.02 names the first and last, and `FF_TEST_MD_DSN` is the Timescale counterpart.
- **Why:** the task requires the test variables, and a fixed host port fails on machines where 5432 is already in use (it was on the implementing machine).
- **Impact:** compatible extension; no service reads these variables, and no existing contract changes. 01.03 must let `internal/testutil` read `FF_TEST_*` when it bans `os.Getenv` outside `internal/config`.

### ADR-008 / ADR-014 amendment — 02.01 — 2026-11-08
- **What:** migration `0001_core.sql` adds `CREATE UNIQUE INDEX uq_tasks_original_key ON workflow_tasks(run_id, task_key) WHERE supersedes_task_id IS NULL`, recorded in `00E` §2.
- **Why:** `UNIQUE (run_id, task_key, supersedes_task_id)` treats NULLs as distinct, so two original (non-rerun) tasks could share a key in one run. Task 02.01 §5 requires the index.
- **Impact:** compatible extension (a new index); rerun rows (ADR-008) still reuse a key once per superseded task. No column, table or existing constraint changes. Tested by `TestSchema_Constraints`.

### ADR-015 / ADR-017 amendment — 02.04 — 2026-11-11
- **What:** two additions recorded in `00E`.
  - `FF_AUTH_DISABLED` (`00E` §6, default `false`). It lets every request through as the dev admin until 02.05 ships API keys, and config validation rejects `true` when `FF_ENV=prod`.
  - The error envelope's `details[]` entries gain optional `code` and `task_id` fields (`00E` §4), so `INVALID_WORKFLOW` can return each DAG issue's stable code (task 02.04 §4 and §8: `details[].code=CYCLE`).
- **Why:** both are required by task 02.04. `apperrors.Detail` had only `field` and `message`.
- **Impact:** compatible extension. A new optional env var with a safe default, and two optional JSON fields. No existing field, code or route changes. 02.05 keeps `FF_AUTH_DISABLED` as a dev/test-only switch (its §5). Tested by `TestLoad_AuthDisabledRejectedInProd` and `TestContract_API`.

### ADR-015 amendment — 02.05 — 2026-11-11
- **What:** two additions recorded in `00E`.
  - `FF_API_RATE_LIMIT_RPS` (`00E` §6, default 50). It sets the per-key token bucket; the burst is 2×, and the `worker` and `ai-readonly` service roles get 4× both.
  - The metric `flowforge_audit_write_failures_total` (`00E` §11.1).
- **Why:**
  - Task 02.05 names the variable and the counter.
  - Deriving the burst and the service-role limits from one variable avoids three more variables for what the task describes as fixed relations.
- **Impact:** compatible extension: a new optional env var with the task's default, and a new counter. Audit writes are best-effort by the task's documented decision (availability over audit completeness; `docs/api/authentication.md`), so an audit outage never fails a request. Tested by `TestLimiter_*`, `TestRateLimit_*` and `TestAudit_WriteFailureIsCountedAndRequestProceeds`.

### ADR-004 amendment — 03.01 — 2026-11-11
- **What:** three changes recorded in `00E`.
  - `00E` §8: `PollTask` returns `tasks[]`, at most `free_capacity` (was "optional Task").
  - `00E` §8: `HeartbeatResponse` adds `server_time` and `stale_attempt_ids`.
  - `00E` §11.1: the metrics `flowforge_grpc_requests_total{method,code}` and `flowforge_grpc_request_duration_seconds{method}`.
- **Why:**
  - Task 03.01 claims `LIMIT $free` and guarantees "never more than `free_capacity` tasks per poll". 03.03's runtime polls with `free_capacity = capacity - active`, which only makes sense if a poll can return several tasks.
  - Task 03.01 §4 specifies the heartbeat fields and a metrics interceptor.
- **Impact:** compatible. The proto did not exist before this task, so no client depended on the singular shape. Fields are additive, and the metrics are new. Tested by `TestClaim_ExactlyOnceUnderRace` and `TestHeartbeat_StaleAndCancelled`.

### ADR-020 / ADR-004 amendment — 03.02 — 2026-11-14
- **What:** three additions recorded in `00E`.
  - `00E` §3.1: the task transition `READY → FAILED`, used when input resolution fails. It is non-retryable, creates no attempt, and its `task.failed` event carries `error_code: INVALID_INPUT`.
  - `00E` §6: `FF_SCHED_HTTP_ADDR` (default `:8081`), which serves the scheduler's `/metrics`, `/healthz` and `/readyz`. Also `FF_QUEUE_LIMITS` (default unset, meaning unlimited): `queue=n` caps on `QUEUED`+`RUNNING` tasks per queue across all runs.
- **Why:**
  - Task 03.02 §4 fails a task whose input cannot be resolved, but `00E` §3.1 had no move from `READY` to `FAILED`.
  - The task names `FF_QUEUE_LIMITS` and an obs server for `flowforge-scheduler`, and `00E` §6 had neither.
- **Impact:** compatible extension. One transition is added and none removed. The default resolver (identity) never fails, so the transition first matters with 03.06's templating. The two new env vars are optional with safe defaults. The `statemachine` transition-table test now includes the new row (a separate suggested commit). Tested by `TestScheduler_InputResolutionFailure`, `TestProcessRun_InputFailureAndLimits`, `TestLoad_QueueLimits` and `TestRun_CompletesDAGRuns`.

### ADR-004 / ADR-007 amendment — 03.03 — 2026-11-14
- **What:** additions recorded in `00E`.
  - `00E` §6: `FF_WORKER_SHUTDOWN_GRACE` (`30s`) and `FF_WORKER_ENABLE_CRASH_HANDLER` (`false`, and rejected when `FF_ENV=prod`), both named by task 03.03. Also `FF_WORKER_HTTP_ADDR` (`:8082`) for the worker's `/metrics`, `/healthz` and `/readyz`.
  - `00E` §11.1: `flowforge_worker_task_outcomes_total{outcome}` and `flowforge_worker_log_lines_dropped_total`.
- **Why:**
  - The task asks for "task outcome counters" and counted log drops, but `00E` named neither.
  - A worker's metrics need a listener, and `00E` §6 had none for the worker.
  - The crash handler kills the process on request, so it must never be enabled in production.
- **Impact:** compatible extension. The env vars are optional with safe defaults, and the metrics are new. The worker reports two new error codes: `WORKER_SHUTDOWN` (retryable) for attempts cancelled by its own shutdown, and `INVALID_RESULT` (not retryable) for a result that isn't valid JSON. Both are handler-level codes in `task_attempts.error_code`, not `00E` §4 API codes. Tested by `TestLoad_WorkerShutdownAndCrashHandler`, `TestWorker_GracefulShutdown`, `TestWorker_FailureClassification` and `TestRun_ExecutesAndShutsDownGracefully`.

### ADR-021 / ADR-007 amendment — 03.04 — 2026-11-15
- **What:**
  - **Clock for a retry's `available_at`.** It is set from the injected clock, as `clock.Now() + NextRetryDelay`, through a new optional `TaskMutation.AvailableAt`. The database's `now()` is no longer used for it. Attempt deadlines are unchanged: the database sets them at claim time.
  - **`00E` §11.1:** the metric `flowforge_loop_errors_total{loop}`, with the new allowed label `loop` (`scheduler`, `timeout`, `recovery`).
  - **`00E` §6:** `FF_FAILPOINTS`, for test builds only. `FF_WORKER_LEASE_TTL` and `FF_WORKER_HEARTBEAT` are now also read by the scheduler.
- **Why:**
  - **Clock.** ADR-021 lists retry `available_at` among the uses of the database clock. Task 03.04 sets it from `clock.Now()` and requires every time compared in SQL to be a parameter from the injected clock, with tests driving a `clock.Fake`. The task file outranks `00A` (`00C` §2.12). This also matches 03.01's claim query, which already compares `available_at <= $now` on the API clock, so promotion and claiming now share one time base.
  - **Metric and label.** The task names the metric, and `loop` was not an allowed label.
  - **Variables.** Recovery's fallback bound is 3×heartbeat + lease TTL.
- **Impact:**
  - Compatible. Without `AvailableAt` the old database-clock behavior is unchanged.
  - In production every service runs on an NTP-synced host clock, so the two time bases differ only by skew. Retry delays are in seconds, so that skew cannot reorder them.
  - Tested by `TestRetry_BackoffOnTheFakeClock`, `TestRetryOutcomeHandler`, `TestRunTicking_BacksOffAndRecovers` and `TestLoops_SurviveDatabaseOutage`.

### ADR-020 / ADR-007 amendment — 03.05 — 2026-11-15
- **What:**
  - **`00E` §3.3:** three run transitions, CREATED → CANCELLED, PAUSED → CANCELLED and PAUSED → FAILED.
  - **`00E` §6:** `FF_CANCEL_GRACE` (`30s`, read by the API).
  - **Event payload:** `run.failed` carries an optional `reason` (`WORKFLOW_TIMEOUT`).
  - **Worker-reported cancellation:** `FailTask(error_code=CANCELLED)` now ends the attempt `CANCELLED` instead of `FAILED`.
  - **Mechanism:** a cancel request shortens the run's existing `deadline_at` to `now + FF_CANCEL_GRACE`, or to `now` with `force`. `TimeoutLoop` force-cancels at the run deadline. No new column.
- **Why:**
  - Task 03.05 cancels from CREATED and PAUSED and enforces the workflow deadline while PAUSED, and `00E` had none of those moves.
  - It also specifies attempt and task `CANCELLED` for a worker that honours a cancel.
  - Reusing the deadline gives the timeout and the cancel grace a single enforcement point. It avoids a migration and a change to the tests that pin the migration count.
- **Impact:**
  - **Compatible:** transitions and an optional field are added and nothing is removed; existing runs behave as before.
  - **Breaking-looking but not breaking:** a cancelled run's `deadline_at` reads as the grace's end, not the original workflow deadline. Nothing depends on the original after a cancel.
  - **Changed tests:** `transitions_test.go` (the `00E` copy and one event case) and 03.03's `TestWorker_ServerCancellation`, which now expects an attempt CANCELLED instead of FAILED.
  - **Tested by:** `TestCancel_*`, `TestPause_RunningFinishesNothingNewUntilResume`, `TestWorkflowTimeout_FailsRunAndCancelsTasks`, `TestProcessRun_CancelRequested`, `TestTimeoutLoop_EndsOverdueRuns` and `TestContract_API`.


### ADR-008 / ADR-020 amendment — 03.06 — 2026-11-15
- **What:**
  - **`00E` §3.3:** run transition FAILED → RUNNING, used only by a remediation rerun. `completed_at` is cleared on any move back to RUNNING.
  - **`00E` §3.4 and validation:** a new issue code `INVALID_REFERENCE`, for a `${…}` placeholder that doesn't parse and for a placeholder or `run_if_expr` path naming an unknown or non-ancestor task. Expression references that were `INVALID_RUN_IF` (02.02) now use it; syntax errors stay `INVALID_RUN_IF`.
  - **`00E` §9:** `GET /runs/{run_id}/tasks` lists head instances by default; `?include_superseded=true` lists every generation.
  - **Event payload:** `run.resumed` gains optional `actor`, `superseded_task_ids` and `rerun_task_ids`, and reuses `reason`.
  - **Scheduler seams:** `InputResolver` and `ExprEvaluator` now receive the task's head **ancestors**, not only its direct dependencies (a superset, so `EvaluateReadiness` is unchanged). An optional `scheduler.RunBinder` lets an evaluator read the run input.
  - **Rerun restarts the workflow deadline** at `now + timeout_seconds`.
- **Why:**
  - Task 03.06 allows a rerun of a FAILED run, which `00E` §3.3 had as terminal.
  - The task names `INVALID_REFERENCE` for every bad reference.
  - It asks for head-only listing by default, and for templates and expressions that read any ancestor and `run.input`.
  - Without the deadline restart, a run that failed on its workflow timeout would fail again at once.
- **Impact:**
  - **Compatible:** a transition, an issue code and optional payload fields are added. Before this task no row could be superseded, so the head-only default lists exactly what it listed before.
  - **Changed existing behavior:**
    - A definition with a non-ancestor expression reference is still rejected, but with code `INVALID_REFERENCE` instead of `INVALID_RUN_IF`.
    - `IsTerminalRun(FAILED)` stays true: only an operator's rerun reopens a FAILED run, and the scheduler never does.
  - **Changed tests:**
    - `dag/validate_test.go`: two expectations now use `INVALID_REFERENCE`.
    - `transitions_test.go`: the `00E` copy, and one event case.
    - The scheduler fake store now copies `run_if_expr` and `config`.
  - **Tested by:** `TestResolve_*`, `TestEval_*`, `TestExpr_RandomInputsNeverPanic`, `TestValidate_Table`, `TestPlanRerun`, `TestProcessRun_ExprAndTemplatesSeeAncestors`, `TestTemplating_*`, `TestConditional_MarketDataFailureBranch`, `TestRerun_*` and `TestContract_API`.

### ADR-009 amendment — 03.07 — 2026-11-17
- **What:**
  - **Relay transaction:** `outbox.RelayLoop` locks a batch of unpublished rows with `FOR UPDATE SKIP LOCKED` and publishes them inside the same transaction, which also asserts the epoch. A `PublishTimeout` (10 s) bounds it. Only the prefix the `Publisher` reports delivered (`PartialError`) is marked.
  - **Publisher selection:** `FF_EVENT_PUBLISHER=log|none|kafka`. The default `log` writes debug lines; `none` discards events but marks them published; `kafka` is a startup error until 05.01.
  - **Event channel:** `events.Recorder.Record` sends `NOTIFY ff_events` (empty payload) for every run event, in its transaction.
  - **SSE stream:** `GET /api/v1/events/stream` reads `workflow_events`. It stays behind a commit horizon: a missing id holds the stream until it commits, or until it is missing for 1 s, or until the row after it is older than 30 s. The envelope comes from the outbox while that row exists and is rebuilt after.
  - **Retention:** a new metric `flowforge_retention_deleted_rows_total{kind}`; the existing allowed label `kind` is reused.
  - **Config:** `FF_SSE_MAX_CONNECTIONS` and `FF_RETENTION_*`, recorded in `00E` §6.
- **Why:**
  - **The relay transaction:** task 03.07 §4 asks for `FOR UPDATE SKIP LOCKED`, which only protects rows while the transaction is open. `00C` §9 says a transaction never spans a network call, but the task file ranks higher (`00C` §2.12). Asserting the epoch in that transaction also stops a deposed leader from marking rows.
  - **The commit horizon:** `workflow_events.id` comes from a sequence assigned at insert, so a cursor that only moves forward would lose an event that commits after a higher id. The task requires no gaps.
  - **The rebuilt envelope:** `workflow_events` stores no envelope, and outbox rows are deleted after 3 days.
- **Impact:**
  - **Compatible:** an endpoint, a NOTIFY channel, config keys, a metric and optional repository methods are added. `persistence.EventView` gains an optional `Envelope`. No table or column changes.
  - **Cost:**
    - A publish holds the outbox row locks and the epoch share lock for up to `PublishTimeout`, so a new leader's epoch raise can wait that long.
    - Transactions that send NOTIFY commit one at a time (a Postgres global lock).
  - **Changed tests:**
    - 02.05's `TestRBAC_Matrix` serves the streaming operation under a short deadline, because a 200 is an endless stream.
    - The 02.04 contract harness registers a `text/event-stream` decoder.
  - **Tested by:** `TestRelay_*`, `TestRelayPG_*` (including the failpoint crash test), `TestStream_*`, `TestStreamPG_*`, `TestHub_*`, `TestLoop_*`, `TestLoopPG_*` and `TestContract_API`.

### ADR-007 amendment — 03.08 — 2026-11-17
- **What:**
  - **Firing:** cron triggers fire through the idempotent run start, with `Idempotency-Key` = `cron:<trigger_id>:<fire time, Unix seconds>` and the run's `trigger_id` set.
  - **Fire loop:** `cron.Loop` locks due triggers with `FOR UPDATE SKIP LOCKED` in an epoch-fenced transaction. It advances `next_fire_at` conditionally on its old value and audits each fire as `system:cron`.
  - **Missed fires:** after `FF_CRON_MISSED_GRACE` (60 s), `skip` drops them and `catch_up_one` starts the oldest once. Catch-up is capped at 24 h.
  - **DST:** a schedule fires at each wall-clock time once. A time in a spring-forward gap fires at the gap's end; a fall-back repeat fires on its first occurrence only.
  - **Additions in `00E`:** `FF_CRON_MISSED_GRACE` (§6) and `flowforge_cron_fires_total{outcome}` (§11.1).
  - **Trigger validation:** errors are `400 INVALID_ARGUMENT` with the field.
- **Why:**
  - The task requires at most one run per fire across crashes and concurrent or failed-over loops. The idempotency key gives that without a new table.
  - Idempotency keys are cleared after 24 h (03.07), which is the catch-up cap.
  - `00E` §4 defines 422 only for `INVALID_WORKFLOW`, so the task's "422/400" uses the existing 400.
- **Impact:**
  - **Compatible:** a config key, a metric, endpoints already listed in `00E` §9, and a failpoint (`cron/after-start-before-advance`). No schema change; `cron_triggers` is from 0004.
  - **Changed tests:** the contract harness's sample path gains `{trigger_id}`.
  - **Tested by:** `TestNextFire`, `TestParse_Rejects`, `TestLoop_*`, `TestCronPG_*` (including the failpoint crash test) and `TestContract_API`.

### ADR-007 amendment — 03.09 — 2026-11-18
- **What:** recovery's staleness fallback (`ListOrphanedAttempts`) abandons any `RUNNING` attempt silent for 3×`FF_WORKER_HEARTBEAT` + `FF_WORKER_LEASE_TTL`, whatever its worker's lease. Before, it skipped attempts whose `worker_id` held a live lease. `RecoveryRepo.OrphanedAttempts` loses its `alive` parameter.
- **Why:** the 03.09 e2e suite found that a worker killed and restarted under the same id re-registers within its lease. The dead incarnation's attempts then belonged to a "live" worker. The lease never expired, so they stayed `RUNNING` until their deadline, which is an hour by default. A lost PollTask answer leaves the same gap. A live worker heartbeats every attempt it runs, so silence alone means no live process knows the attempt. That makes the lease check redundant for live work and wrong for these cases.
- **Impact:**
  - Compatible: no schema, API or configuration change, and the bound is unchanged.
  - A worker that is alive but cannot heartbeat for the bound loses its attempts, as it already did through lease expiry, which is shorter.
  - Tested by `TestWorkerLoss_FallbackForRestartedWorker` (it failed before the fix: the attempt stayed `RUNNING`), the other `TestWorkerLoss_*` tests, and the e2e scenarios `TestWorkerRestartedWithSameID` and `TestSoakChaos`.

### ADR-006 / ADR-005 amendment — 04.04 — 2026-11-21
- **What:** compatible extensions of the Raft KV contract.
  - **Proto fields:** `GetResponse` and `ListResponse` gain `applied_index`, `leader_now_ms` and `stale`. `ListRequest.start_key` and `ListResponse.next_key` page a listing.
  - **Error metadata:** KV errors carry ErrorInfo metadata `result_code`, the FSM outcome, for example `LEASE_EXPIRED`.
  - **Config:** `FF_RAFT_PROPOSAL_TIMEOUT` (`3s`) and `FF_RAFT_HTTP_ADDR` (`:8083`).
  - **Leadership transfer:** `node.Node.TransferLeadership`.
  - **Paged listing:** `fsm.FSM.ListFrom`.
  - **Server metrics:** `flowforge_raft_requests_total{method,code}`, `flowforge_raft_request_duration_seconds{method}`, `flowforge_raft_read_index_duration_seconds` and `flowforge_raft_leases_swept_total{outcome}`.
- **Why:** each one is something task 04.04 needs.
  - **`applied_index`, `leader_now_ms`, `stale`, `next_key`:** the task requires them on read responses, and the 04.01 proto lacked them.
  - **`result_code`:** separates `LEASE_EXPIRED` (re-grant) from `LEASE_NOT_FOUND` behind the single `NOT_FOUND` code that 00E §4 allows.
  - **`FF_RAFT_PROPOSAL_TIMEOUT`:** the task names it.
  - **`FF_RAFT_HTTP_ADDR`:** the binary must serve its `obs` endpoints somewhere, and 00E §6 had no port for them. `:8083` follows the API (8080), scheduler (8081) and worker (8082).
  - **`TransferLeadership`:** the binary's graceful shutdown needs it.
  - **`ListFrom`:** makes `next_key` possible.
- **Impact:**
  - **Compatible:** fields and methods are added only; no existing field, signature or behaviour changes.
  - **Unchanged config:** `FF_RAFT_PEERS` keeps its format. Nodes still know each other only by peer address, so `leader_hint` stays a node id. The client maps ids to endpoints with `Cluster.Status`.
  - **Tested by:** `TestTransferLeadership_*`, `TestListFrom_ContinuesAtStartKey`, `TestLoad_RaftServerDefaults` and the `internal/raftkv/server` and `internal/raftkv/client` suites.

### ADR-005 / ADR-003 amendment — 04.05 — 2026-11-22
- **What:**
  - **Keep-alive formula (defect fix in 04.03's FSM):** keep-alive now sets `expires_at = max(expires_at, ts + ttl)` instead of `max(expires_at, ts) + ttl`.
  - **Worker key value:** `/workers/{id}` gains `key_id` and `lease_token` (00E §5.2).
  - **Activation order:** the scheduler's leader election activates its epoch in Postgres (`EpochFence`) before announcing leadership.
- **Why:**
  - **Keep-alive:** 00E §5.2, which outranks the 04.03 task file, says keep-alive "extends from its own `cmd.ts_ms`". The old formula added a whole TTL per renewal whenever renewals came faster than the TTL, as they always do (leader renew 3 s against a 10 s TTL; worker heartbeat 5 s against 15 s). Expiry then ran ahead without bound, so a crashed scheduler or worker would keep its lease for minutes or hours after a long run. 04.05's leader-failover test exposed it.
  - **`key_id`:** keeps one worker id per API key.
  - **`lease_token`:** a worker's heartbeats may reach any API instance, which must renew from the key alone.
- **Impact:**
  - **Replicated state:** FSM behaviour changes only for keep-alive. Replicas stay deterministic and the snapshot format is unchanged. A cluster running older binaries must be upgraded together, since mixed versions would compute different expiries; nothing is deployed yet.
  - **Value fields:** the new ones are additive.
  - **Tests:** the 04.03 lease test's expected expiries changed with the formula, and 04.04's expiry test moved its boundary by 1 ms.
  - **Tested by:** `TestLeases_*` (fsm), `TestLeases_ExpiryJudgedByLeaderClockAndSwept`, `TestElector_StepsDownBeforeTheServerExpires`, `TestRegistry_*`.

### ADR-002 / ADR-019 amendment — 04.06 — 2026-11-22
- **What:** compatible extensions for operating the Raft cluster.
  - **`Cluster.Status`** gains `state`, `peers` (match index, lag, reachable), `state_hash`@`state_hash_index`, `snapshot_index`, `first_index` and `uptime_ms`.
  - **`Cluster.Health`** gains `status` (`READY`/`NOT_READY`: within 100 applied entries of the leader's commit, which the node records from appends and heartbeats) and the applied and commit indexes.
  - **A new `Admin` gRPC service** (`TransferLeader`, `SnapshotNow`, `Compact`), gated by `FF_RAFT_ADMIN_TOKEN`.
  - **Config:** `FF_RAFT_SNAPSHOT_ENTRIES` and `FF_RAFT_SNAPSHOT_TRAILING` are mapped.
  - **Node:** `node.Node` gains `SnapshotNow`, `CompactNow` and new `Status` fields. A heartbeat whose commit index is past the node's log is capped at the node's commit.
  - **Compose:** services `raft-1..3` (profile `raft`).
- **Why:**
  - **Status, Health, Admin and config:** task 04.06 asks for them.
  - **The heartbeat cap:** a node restarted with an empty data directory under its old id otherwise panics in the raft library ("tocommit out of range"). The cap only withholds a commit; it never commits anything the leader didn't.
  - **The wipe procedure:** recovering such a node needs a leadership transfer, because raft never lowers a match index (runbook `raft-quorum-loss.md`). It is not safe in general: a wiped node has forgotten its log and vote, which can lose a committed write. It is documented as a guarded last resort (one node, a live leader, the other follower at lag 0); the safe fix is dynamic membership (FR-RAFT-11).
- **Impact:**
  - **Compatibility:** proto fields and the service are added only; existing fields keep their meaning.
  - **Health:** it is now stricter than in 04.04 (it also requires the node to be within the lag bound).
  - **Ports:** the in-container client port is 00E §6's `7000`, published as host `7001`–`7003`; the peer port is `7100`, internal only. The task text had peer 7000 and client 7001–7003; 00E wins.
  - **Tested by:**
    - `TestNode_SnapshotNowAndCompactNow`, `_AutomaticSnapshotCompactsTheLog`, `_StatusReportsStateAndPeerProgress` and `_WipedFollowerSurvivesAndCatchesUp`;
    - `TestStatus_*`, `TestHealth_*`, `TestAdmin_*` and `TestSnapshot_WipedFollowerRecoversViaSnapshot`;
    - `TestAdminAndMetrics_AgainstACluster`;
    - `TestCompose_ClusterServesSurvivesALeaderKillAndTransfers`.


### ADR-003 / ADR-005 amendment — 04.07 — 2026-11-22
- **What:** the Raft-coordinated control plane, as compatible extensions.
  - **Config:** `FF_COORDINATION` (`local`, the default and the previous behaviour, or `raft`) for the API and scheduler; `FF_SCHED_NODE_ID` (default: the hostname). In raft mode `FF_WORKER_LEASE_TTL` must be ≥ 3 s, 3× the Raft election timeout.
  - **Fencing:** `coordination.PGFence` implements `EpochFence` with `ClusterRepo.SetEpochIfGreater` and records `scheduler.leader_changed` in the same transaction. Re-activating the stored epoch for the same node succeeds (a retried activation); any other non-increase is an error and the term does not start.
  - **Worker liveness:** `workerapi.RaftLeaseProvider` implements `LeaseProvider`. Register and Renew write Postgres, then Raft; Raft failures other than a conflict degrade (logged, counted, call succeeds), and Raft calls there are bounded at 2 s. `Expired` reports a worker only when Raft holds no live lease **and** Postgres has not seen it within the TTL; a failed Raft read is an error, so nothing is abandoned.
  - **Events:** `worker.registered` is recorded by `workerapi.Service.Register`.
  - **REST:** `GET /api/v1/cluster/status` (viewer). Its `/internal/v1` alias is left to 06.02, which owns that route group.
  - **Small additions:** `coordination.CurrentLeader` (a non-candidate read of the leader key); the test helper `internal/testutil/epochguard`; `pg.PoolOption`/`pg.SessionParam`.
  - **Bounded fencing (code review):** `PGFence.LockTimeout` (default 2 s, `SET LOCAL lock_timeout`) bounds the activation's wait for a deposed leader's share lock, and the scheduler's sessions set `idle_in_transaction_session_timeout = 10s`, so Postgres ends a frozen leader's open transaction.
  - **Mode switch:** a local-mode scheduler refuses to start when `cluster_state.epoch` ≠ 0 (raft mode ran on that database) and names the reset.
  - **Lease safety (code review):** a heartbeat never revives a worker deregistered meanwhile nor renews another key's lease; `WorkerRegistry`'s best-effort revokes have their own 1 s bound (a 04.05 defect: they ignored the caller's deadline).
  - **Compose:** `flowforge-migrate`, `flowforge-api`, `scheduler-1..3`, `worker-bootstrap`, `worker-1..2` in profiles `raft` and `full`; `postgres` also joins `raft`; `deploy/docker/Dockerfile.service` builds every Go service.
- **Why:**
  - **Task 04.07 §4.**
  - **The Postgres condition in `Expired`** is what keeps a Raft outage from looking like a worker outage. A worker that kept heartbeating has an expired Raft lease until its first heartbeat after quorum returns; without the condition the new leader would abandon it in that window (00_MASTER §6.2: "no spurious reassignment"). It only ever makes recovery more conservative: Raft expiry stays necessary.
  - **Postgres in the `raft` profile:** Compose cannot require two profiles, and a `raft`-only project with services depending on `postgres` is invalid, which would break 04.06's `make raft-up`.
- **Impact:**
  - **Defaults:** unchanged, since `local` is the default; the e2e suite passes in both modes.
  - **Deposed leader:** a scheduler deposed mid-decision exits on STALE_EPOCH, as the `Runner` contract already required, and needs a restart policy to come back as a candidate.
  - **Takeover time** is about `FF_LEADER_TTL` + `FF_LEADER_RENEW`, so the 10 s target needs `FF_LEADER_TTL` ≤ about 7 s; the 00E defaults (10 s / 3 s) are unchanged and the Compose demo uses 6 s / 2 s.
  - **Tested by:**
    - `TestRaftLease_*`, `TestFencing_DeposedLeaderCannotCommit`, `TestEpochGuard_*` and `TestClusterStatus_*`;
    - `TestRegister_RecordsWorkerRegistered` and `TestLoad_Coordination`;
    - the `TestRaft_*` e2e tests.

### ADR-019 amendment — 04.08 — 2026-11-23
- **What:**
  - **Container-level network faults** use `docker network disconnect` (`test/fault/dockerctl`), not Toxiproxy. Latency is injected only in process, with 04.02's `transport.Fault`.
  - **The Raft fault suite** (`test/fault/raft`, build tag `fault`) runs at two levels:
    - in process on `kvtest`, at the production Raft timing; this is what CI runs;
    - container level on the Compose `raft-1..3`, with `FF_FAULT_CONTAINERS=1`; this runs nightly.
  - **`kvtest` gains test-harness options:**
    - `Options.Faults` (with `Partition`, `Heal`, `SetFaults`) and `FaultSeed`;
    - `Options.MemberClock`;
    - `Options.WrapStorage`;
    - `Cluster.Backup`/`Restore`.
  - **Lint** builds the `fault` tag too, and lifts forbidigo for `test/fault/` as for `test/e2e/`.
- **Why:**
  - **Disconnect over Toxiproxy:** the task allows either if documented. A disconnect is a clean partition for peers and host clients alike, and needs no extra service or image. Latency is deterministic (seeded) in process.
  - **The harness options:** scenarios 5, 6, 7, 9, X3 and X4 need them.
- **Impact:**
  - **No production code or contract changes.** The `kvtest` additions are opt-in, and existing users are unchanged.
  - **No Toxiproxy service** in Compose; ADR-019's "Toxiproxy" remains an option for later latency work at container level.

### ADR-010 amendment — 05.01 — 2026-11-24
- **What:**
  - **The envelope stays the 00E §7 shape** (`event_id`, `event_type`, `event_version`, `occurred_at`, `producer`, `correlation_id`, `aggregate_id`, `trace`, `payload`), which the outbox has produced since 03.07. Task 05.01 §4 cites an "00E §7.2" shape (`schema`, `schema_version`, `data`, …) that 00E does not define; 00E wins (00C §2.12).
  - **The Go envelope type moves to `pkg/events.Envelope[T]`**, beside the schema validator; `internal/events.Envelope` becomes an alias of `Envelope[json.RawMessage]`. The JSON is unchanged.
  - **Schema names** follow 00E's form (`envelope.v1`, `market_tick.v1`): `flowforge_event.v1`, `market_aggregate.v1`, `market_invalid.v1`, and payload schemas `workflow_*.v1`. Compatibility is enforced by a test against `schemas/baseline/`.
  - **New topic `flowforge.dlq`** (3 partitions, 14 d), which 05.08 needs; `market.aggregates` gets `cleanup.policy=compact,delete`. Both are in 00E §7.
  - **New config** `FF_KAFKA_CLIENT_ID` and the placeholder `FF_KAFKA_SECURITY_PROTOCOL` (only `PLAINTEXT` until 09.01) in `config.Kafka` (00E §6).
  - **Test broker:** `internal/kafka/kafkatest` runs the `apache/kafka` image as a generic testcontainer, because the testcontainers Kafka module runs only Confluent's image. Lint lifts the env rule for it, as for `internal/testutil`.
- **Why:** keep one envelope contract and one envelope type; give 05.08 its dead-letter topic; keep the test broker the same image as Compose.
- **Impact:** additive. No JSON, topic or env var changes for existing producers; two call sites convert `statemachine.EventType` to `string`. Dev uses `localhost:19092` from the host (the `FF_KAFKA_BROKERS` default stays `localhost:9092`).

### ADR-011 amendment — 05.02 — 2026-11-24
- **What:** the market-data contract in 00E §12 changes, before any table existed. **Approved by the human** in the 05.02 session (00C §2.4: a contract change), choosing the phase-05 task files over the previous 00E text:
  - **Tables** are `market_ticks`, `market_aggregates`, `market_ingest_state` and `market_replay_jobs` (were `market_ohlcv` and `ingest_watermarks`; no replay table). `market_ticks` gains `late`, `market_aggregates` gains `status` and `version`.
  - **Prices are exact decimals:** `numeric` columns and `shopspring/decimal` in Go (was `double precision`). Only statistics of log returns (volatility, z-score) are `double precision`.
  - **Indicator defaults:** anomaly n = 20, k = 3, at least 10 samples, sample std-dev (was |z| > 4); volatility uses the sample std-dev (was population). The moving average stays the mean of the last 5 closes.
  - **Too-late events** go to the DLQ with reason `too_late` (was `late`, in ADR-011 and FR-KAFKA-09).
  - **Lateness is judged in event time only:** `Classify(windowEnd, watermark, maxLateness)` takes no wall-clock time, so replays classify as the live run did.
  - **Purity is lint-enforced:** depguard `stream-domain-pure` keeps net, os, randomness and every FlowForge package out of `internal/stream/domain`.
- **Why:** every phase-05 task file (05.02–05.10) is written against these names; exact prices avoid float rounding in stored OHLCV.
- **Impact:** no data or code depended on the old names. The future-timestamp bound stays 00E §7's 5 s (the task file says 5 min).

### ADR-010 amendment — 05.03 — 2026-11-25
- **What:**
  - **`market_invalid.v1` makes `source_topic`, `source_partition` and `source_offset` optional** (with its `schemas/baseline` snapshot). A tick the producer rejects before publishing was on no topic. This edit of a published schema version is a one-time exception to the compatibility rule, **approved by the human** in the 05.03 session, because v1 had no producer or consumer yet.
  - **Synthetic event ids follow 00E §7**, `sha1(source|symbol|sequence|event_time)` with `event_time` in Unix nanoseconds, over the task file's `sha256(…)[:32]` (human-confirmed).
  - **New config** `FF_PRODUCER_RATE` and `FF_PRODUCER_HTTP_ADDR` (`config.Producer`, 00E §6). The producer's port is `:8084`.
  - **The synthetic generator uses integer arithmetic only** (prices in cents), so a seed gives the same stream on every platform.
- **Why:** producer-side rejects need a valid DLQ record; 00E outranks the task file on the id formula.
- **Impact:** additive for consumers (fields became optional, none removed). Nothing consumed `market_invalid.v1` before this change.

### ADR-012 amendment — 05.04 — 2026-11-29
- **What:**
  - **The live consumer group is `flowforge-processor`** (`FF_STREAM_GROUP`, task 05.04 §4) rather than ADR-012's `md-live`, and the service is `cmd/flowforge-processor` rather than `marketdata-processor`. Replay groups (05.07) are still separate per replay.
  - **The processor's database setting is `FF_MD_PG_DSN`** (00E §6) rather than the task file's `FF_TIMESCALE_DSN`.
  - **New config** `FF_STREAM_BATCH_SIZE`, `FF_STREAM_BATCH_MAX_WAIT`, `FF_STREAM_ALLOWED_LATENESS`, `FF_STREAM_MAX_LATENESS`, `FF_STREAM_KEEP_RAW` and `FF_PROCESSOR_HTTP_ADDR` (`:8085`), all in 00E §6. Migration `marketdata/0005` adds the nullable `market_ticks.raw jsonb` for `FF_STREAM_KEEP_RAW`.
  - **New metrics** `flowforge_stream_ticks_inserted_total`, `flowforge_stream_dlq_events_total{reason}` and `flowforge_stream_batch_failures_total{stage}` (00E §11.1).
- **Why:** precedence is 00E > task file > 00A; the task file names the group, 00E names the DSN.
- **Impact:** nothing used `md-live` yet. 05.07's replay groups and 05.08's controller tasks must use `FF_STREAM_GROUP` for the live group.

### ADR-011 amendment — 05.05 — 2026-11-30
- **What:**
  - **The dirty set is a table, `market_dirty_windows` (migration `0006`),** rather than memory. `WindowSink.MarkDirty` writes it before the processor commits its offsets, so a crash after the commit cannot lose a recompute. A `generation` per mark lets a cycle clear only the marks it handled. It is capped by `FF_STREAM_DIRTY_MAX` (100 000): past it `MarkDirty` returns `aggregator.ErrBacklogFull`, and the processor retries its batch uncommitted (the backpressure 05.06 extends).
  - **`final` uses the symbol's own watermark:** its latest stored tick minus the allowed lateness, at or past the window end. It depends only on stored ticks, so a replay into a fresh database gives the same statuses. A quiet symbol's last windows stay `open` until it trades again.
  - **The write guard covers every computed column,** not just `input_hash`: status and indicators change without the ticks changing. `input_hash` keeps its 00E meaning (the window's tick set).
  - **Indicators read the preceding final windows only.** When a final close changes, or a window becomes final, the next `aggregator.CascadeDepth` (20) stored windows are marked dirty.
  - **New config** `FF_STREAM_PROVISIONAL_INTERVAL` (5 s) and `FF_STREAM_DIRTY_MAX`; **new metrics** in 00E §11.1.
- **Why:** an in-memory set loses work on a crash after the offset commit, which breaks FR-KAFKA-10; a status derived from ingest state would differ between replays.
- **Impact:** additive (a new table and index, new config and metrics). 05.06 reads `Aggregator.Backlog` for its pause/resume; 05.07's replays mark windows through the same `MarkDirty`.

### ADR-011 amendment — 05.06 — 2026-11-30
- **What:**
  - **Commits are tracked per partition, not per poll:** the processor runs bounded stages with several batches in flight, and an ack tracker commits each partition's offsets only up to its oldest unfinished batch, at most once per `FF_STREAM_COMMIT_INTERVAL` (1 s), and synchronously on a revoke and at shutdown. Commit-after-write is unchanged: no offset is committed before it and every lower offset of its partition are durable.
  - **A second consumer flavour,** `kafka.NewStreamConsumer`: cooperative-sticky balancing, no `BlockRebalanceOnPoll`, and a `kafka.Rebalancer` whose `Revoked` drains (within `FF_SHUTDOWN_TIMEOUT`) and commits before the partitions move. 05.01's `NewConsumer` is unchanged.
  - **Backpressure pauses the fetch** while the fullest stage queue is at 3/4 of its depth or the aggregator's dirty set at its cap, and resumes at 1/4 and below 90 %.
  - **Readiness:** `/readyz` fails once TimescaleDB writes have failed for 10 s.
  - **New config** `FF_STREAM_QUEUE_DEPTH`, `FF_STREAM_DECODE_WORKERS`, `FF_STREAM_PERSIST_WORKERS`, `FF_STREAM_COMMIT_INTERVAL`, `FF_SHUTDOWN_TIMEOUT` and `FF_STREAM_SESSION_TIMEOUT`; **new metrics** `flowforge_stream_backpressure_pauses_total`, `flowforge_stream_queued_batches` and `flowforge_stream_commits_total{result}` (00E §6, §11.1).
- **Why:** FR-KAFKA-11/12. A per-poll commit loop cannot run batches in parallel or drain on a revoke.
- **Impact:** delivery stays at least once; up to one commit interval of processed records is read again after a crash. `processor.Pipeline.Run` now takes the consumer (`Run(ctx, cons)`), and `processor.Deps` no longer carries it (the pipeline is the consumer's `Rebalancer`).

### ADR-012 amendment — 05.07 — 2026-12-01
- **What:**
  - **Replay group name** is `flowforge-replay-<replay id>` (task 05.07 §4) rather than ADR-012's `md-replay-<id>`.
  - **A replay joins no consumer group.** It reads its partitions by direct assignment (`kafka.NewPartitionReader`, `ConsumePartitions`) from offsets resolved at start, up to the end offsets captured at start, and commits no Kafka offsets: its progress (the pipeline's durable prefix per partition) is saved to `market_replay_jobs.progress` instead, through the pipeline's unchanged `Consumer.CommitOffsets` seam. The group name keys only the replay's own `market_ingest_state` rows (fresh watermarks).
  - **The replay flag:** `processor.Config.Replay` judges `future_timestamp`/`too_old` at each record's timestamp instead of the clock; `processor.Config.Keep` filters valid ticks (symbols, event-time range) without storing, DLQ-ing or marking them, while their offsets count and they still advance the lateness watermark (as live). Both are optional fields whose zero values keep the live behaviour.
  - **Replay DLQ writes are suppressed and counted** (`progress.dlq_suppressed`), as the task file decides.
  - **New config** `FF_REPLAY_MAX_EVENTS_PER_SEC` (`config.Replay`, which embeds `config.Processor`); `flowforgectl replay start|status|cancel` reach the database and brokers directly, not through the API.
  - **Additive APIs:** `kafka.NewPartitionReader`, `(*kafka.Consumer).PausePartitions`, `domain.ValidSymbol`; sqlc queries `internal/persistence/mdqueries/replay.sql`.
- **Why:** precedence is task file > 00A for the name; direct assignment is the only way to guarantee a replay never moves a group's offsets and still gets a bounded, per-partition range; the record timestamp makes replay decisions match the live run's (determinism).
- **Impact:** additive. The live processor, its group and its tables are unchanged; 05.10's REPLAY_RANGE handler and 06.06's `replay_range` action call `replay.Service` (`Submit`, `Run`, `Get`, `Cancel`).

### ADR-009 amendment — 05.08 — 2026-12-03
- **What:**
  - **The relay no longer holds a transaction while publishing** (supersedes the relay-transaction point of "ADR-009 amendment — 03.07"). A pass reads in one short transaction and marks in another; both assert the epoch. There is no row lease (`locked_until`).
  - **Per-message outcomes:** `outbox.Results`, `ErrPermanent`, `ErrNotAttempted` and `Outcomes` extend the `Publisher` contract. The relay marks every delivered row, not only a prefix, so a failing run holds back only itself. 03.07's publishers behave as before. Failing runs are left out of the next reads (by key, not id), and the relay backs off only when a whole batch failed.
  - **Attempts and dead letters:** migration `0005` adds `outbox.attempts`, `permanent_attempts`, `last_error` and `dead_at` (00E §2). A row failing *permanently* (invalid envelope, too large) `FF_OUTBOX_MAX_ATTEMPTS` (10) times is sent to `flowforge.dlq` and marked dead (`dead_at`, and `published_at` so it leaves the backlog and is pruned). Transient failures are retried without limit.
  - **The Kafka publisher** is `FF_EVENT_PUBLISHER=kafka` (00E §6), not the task file's `FF_OUTBOX_PUBLISHER=kafka|noop`; `none` is the no-op, and the default stays `log`.
  - **Its producer allows cancelling in-flight idempotent records** (`kafkapub.NewProducer`, `kgo.AllowIdempotentProduceCancellation`). Other producers are unchanged.
  - **Additive APIs:** `kafka.Producer.ProduceEach`, `kafka.MaxRecordBytes`, `persistence.OutboxFailureRepo`, `OutboxView.Attempts`; metric `flowforge_outbox_dead_letters_total`; `cmd/flowforge-eventtail`.
- **Why:**
  - Task 05.08 §5 forbids holding the transaction while publishing (as `00C` §9 does). Its "claim with `locked_until`, as in 03.07" does not match 03.07, which had no lease; a lease would let an overlapping relay skip a run's leased rows and publish its later rows first, breaking per-run order.
  - A dead letter for a transient failure would empty the outbox into a topic on the same unreachable Kafka.
  - Without cancellation, franz-go waits for an unanswered idempotent request for as long as Kafka is away, whatever the context says: the relay hung, and so would a shutdown (found by the outage test).
- **Impact:** delivery stays at least once, ordered per run. A deposed leader may now finish publishing a batch while the new leader starts (03.07's share lock prevented that): duplicates only, which the task accepts; its marks still fail on the epoch, so ADR-003 holds. Idempotent duplicate-avoidance is given up for cancelled records only. The version pins in three migration test files move from 4 to 5. Tested by `TestRelay_*`, `TestOutcomes`, `TestPublisher_*`, `TestRelayKafka_*`, `TestWorkflowEventsReachKafka` and `TestKafkaOutageDoesNotAffectWorkflows`.

### ADR-015 / ADR-016 amendment — 05.09 — 2026-12-05
- **What:**
  - **Market-data routes:** besides `00E` §9's `ohlcv`, `freshness` and `lag`, the API serves `GET /api/v1/marketdata/symbols` and `/pipeline` (viewer). The same five routes under `/internal/v1/marketdata/*` are for the `ai-readonly` service role only, with tighter limits (200 rows, 24 h, top 20).
  - **A read-only TimescaleDB pool in the API** (`default_transaction_read_only=on`, sqlc queries in `internal/persistence/mdqueries/analytics.sql`). It does not ping at startup, so the API starts while TimescaleDB or Kafka is down; those routes answer 503 with `Retry-After: 2`, except `pipeline`, which answers with `null` parts.
  - **The processor serves `GET /stats`** on its operational listener (`FF_PROCESSOR_HTTP_ADDR`): its counters and DB-write histogram as JSON. The API reads it through the new `FF_PROCESSOR_STATS_URL` and computes rates and the DB-write p95 between two samples.
  - **The processor exports `flowforge_stream_lag` and `flowforge_stream_freshness_seconds`**, refreshed every 15 s. The per-symbol freshness series exist only while at most 50 symbols are seen (no universe is configured anywhere); `symbol="all"` is always exported.
  - **Additive APIs:** `obs.Registry.Names`, `processor.(*Metrics).Snapshot`, packages `internal/stream/monitor` and `internal/stream/quality`.
- **Why:** ADR-016 has the AI service read lag through FlowForge's internal API, which had no route yet; `symbols` and `pipeline` are what a dashboard needs to choose a symbol and show rates (task 05.09 §4). Lag, freshness and the processor's counters live in three places (Kafka, TimescaleDB, the processor's memory), so the API reads each where it is, cached 2 s.
- **Impact:** additive. Existing routes, roles and metrics are unchanged. Tested by `TestContract_API` (via `exerciseMarketData`), `TestMarketData_*`, `TestOHLCVQuery_*`, `TestStatsHandler`, `TestGauges_*`, `TestStreamMetricNames_Golden` and `TestLagAndFreshness_FollowAStalledProcessor`.

### ADR-012 / ADR-008 amendment — 05.10 — 2026-12-06
- **What:**
  - **Controller task types** (`internal/worker/handlers/marketdata`): `ENSURE_PROCESSOR`, `GENERATE_TICKS`, `WAIT_FOR_CATCHUP`, `QUALITY_CHECK`, `REPLAY_RANGE`, `PUBLISH_SUMMARY`, `NOTIFY` and the `AI_INVESTIGATION` placeholder, registered by a worker only with `FF_MD_PG_DSN` (new for the worker, with `FF_STREAM_GROUP` and the new `FF_PROCESSOR_READY_URL`), so an unconfigured worker is never offered their tasks.
  - **`ENSURE_PROCESSOR` checks, it does not start:** the processor stays a service (ADR-012), so ensuring it is waiting for its `/readyz`.
  - **`GENERATE_TICKS` is idempotent by `batch_id`** through migration `0007` (`market_tick_batches`, 00E §12): the first attempt's resolved spec is stored and reused, and a published batch is never published again.
  - **The `AI_INVESTIGATION` placeholder fails** (non-retryable `AI_INVESTIGATION_UNAVAILABLE`) after logging its input, so a failure branch ending in it leaves the run `FAILED` under 00E §3.4; 06.06 replaces it.
  - **The summary "event"** of `PUBLISH_SUMMARY`/`NOTIFY` is the task's result, published as `task.succeeded` (05.08); no new event type or schema.
  - **Workflow definitions in YAML** (`workflows/*.yaml`): `flowforgectl workflows create` converts `.yaml`/`.yml` to the JSON the API takes; the API stays JSON-only.
  - **Additive APIs:** `internal/stream/digest`; `replay.ConfigFrom` (moved out of `flowforgectl`); `kafka.StreamOptions.ClientOpts`; the e2e harness's `WorkerEnv`; the fault-report renderer's `-title`, `-about` and `-ttr` flags; `make test-fault-streaming`.
- **Why:** task 05.10 §4 and ADR-012 (bounded, retry-safe controllers; the task file calls it ADR-013, which in this document is the database layout). A stored marker is the only way a retried attempt can know an earlier one published; checking `market_ticks` cannot tell while the processor lags. A succeeding placeholder would make every stalled run `SUCCEEDED`, which task §8 rules out.
- **Impact:** additive. The marketdata schema moves to version 7, so the four tests that pin it move from 6 to 7. Existing routes, events, topics and handlers are unchanged. Tested by `TestGenerateTicks_*`, `TestWaitForCatchup_*`, `TestCanonicalBatch_MatchesTheGoldenDigest`, `TestWorkflowsCreate_SendsYAMLAsJSON`, `TestMarketDataWorkflow_*` and the streaming fault suite.

### ADR-014 / ADR-016 amendment — 06.01 — 2026-12-08
- **What:**
  - **The `aiops` database migrates with Alembic, not goose:** raw-SQL revisions in `services/aiops/migrations` (`0001` creates `kb_documents`, `kb_chunks` with `vector(384)` and an HNSW index, `investigations`, `investigation_steps`, `eval_runs`), run by `make ai-migrate` and by the Compose `ai-ops` service before it starts. The FlowForge and market-data databases keep goose. Alembic is SQLAlchemy's (approved Python stack); there is no ORM.
  - **AI service HTTP additions to `00E` §10:** `GET /ai/v1/investigations?limit=`, `POST /ai/v1/knowledge/reindex`, `GET /readyz`, `GET /metrics`, the `pending`/`running` statuses, and the AI-service-only error code `NOT_IMPLEMENTED` (501) for routes whose feature lands later (`00E` §10; not added to FlowForge's §4 catalog).
  - **Service authentication:** every `/ai/v1` route needs the bearer key `FF_AI_SERVICE_KEY` (constant-time compare); unset, every call is 401. `ai-readonly` stays the role the AI service's tools use toward FlowForge.
  - **Provider seam (ADR-016):** `aiops.providers.base.LLMProvider` / `EmbeddingProvider`, injected everywhere; `AI_MODE=mock` (default) uses `MockLLM` and `HashEmbedding` and never imports an SDK; live adapters (`AnthropicLLM`, `OpenAICompatLLM`, `OpenAIEmbedding`) load lazily only with `AI_MODE=live`.
  - **Embedding dimension guard:** with `AI_DB_URL` set, startup compares the provider's dimension with `kb_chunks.embedding` and refuses to start on a mismatch; a new dimension needs a migration and a reindex.
  - **New settings and metrics:** the `AI_*` keys and `FF_AI_SERVICE_KEY` in `00E` §6; `flowforge_ai_http_requests_total`, `flowforge_ai_http_request_duration_seconds`, `flowforge_ai_provider_calls_total` in `00E` §11.1.
- **Why:** task 06.01 §4 chooses Alembic for the Python service and names the routes, statuses and tables; goose lives in the Go toolchain, which the AI service's image and CI job do not carry. The reindex and list routes are what 06.03 and the dashboard need; a 501 code keeps unimplemented routes in the contract without pretending they work.
- **Impact:** additive. No Go code, FlowForge route, role, table or metric changes. Tested by `test_migrations_apply_and_roll_back`, `test_dimension_check_fails_fast_on_a_mismatch`, `test_api_requires_the_service_key`, `test_without_a_configured_key_everything_is_refused`, `test_unimplemented_endpoints_answer_501`, `test_openapi_has_not_drifted` and `test_mock_mode_never_imports_a_live_adapter`.

### ADR-015 / ADR-016 amendment — 06.02 — 2026-12-08
- **What:**
  - **The internal read API `/internal/v1` (18 GET routes, `00E` §9):** it is the AI plane's only way to read FlowForge. Every response is a fact or a list of facts with a stable evidence ref (`internalread.ParseRef`; the kinds are in `00E` §9), resolved by `GET /internal/v1/evidence/{ref}`. Every response is redacted, bounded, read in a READ ONLY transaction with a 2 s `statement_timeout`, and marked `Cache-Control: no-store`.
  - **`ai-readonly` enforcement:** the role matches exactly (02.05), so only `ai-readonly` reaches `/internal/v1`. Any method but GET on an internal route is 403 after authentication, for every role.
  - **Error code:** the denial uses the existing `PERMISSION_DENIED` code, not a new `FORBIDDEN_ROLE` code. `00E` §4 is the code catalog and outranks the task file.
  - **The OpenAPI source of truth stays `flowforge.v1.yaml` (`00E` §9):** `api/openapi/internal.v1.yaml` is generated from it by `openapi.Internal`, with a drift test in `make openapi-check`. It is not a second hand-edited spec.
  - **05.09's `/internal/v1/marketdata/*` payloads now come in the internal envelope** (`{data|items, evidence_ref, source, fetched_at}`) instead of the `/api/v1` shape. No consumer existed yet.
  - **Rate limit and audit:** `ai-readonly` keys get their own rate, `FF_AI_READ_RATE_LIMIT_RPS` (default 30, burst 2×), replacing the 4× service-role factor; `worker` keeps 4×. One `AI_READ` audit row is written per (key, `X-FlowForge-Investigation-ID`) pair, sampled in memory; every read is logged at debug.
  - **Dev key:** `FF_AI_BOOTSTRAP_KEY` (dev/test only, refused when `FF_ENV=prod`) stores an `ai-readonly` key named `aiops` at startup; Compose sets it and gives the same value to `ai-ops` as `AI_FLOWFORGE_TOKEN`. Real keys come from `flowforgectl api-keys create --role ai-readonly --name aiops`; the task's `keys create` is the 04.08 command's real name.
  - **Methods on public routes:** a method that no route registers on an `/api/v1` path still answers 400/405 as before. Only `/internal/v1` turns every non-GET method into 403.
- **Why:**
  - **Error code and spec file:** `00E` outranks the task file. A second hand-written spec would drift from the one the contract tests check, and 06.04 still gets the `internal.v1.yaml` it expects.
  - **The internal envelope:** evidence refs are what make "facts vs hypotheses" checkable (06.05, 06.07).
  - **The separate rate:** the 4× factor gave the AI 200/s against a stated 30.
  - **Seeding the key:** it lets the demo run without a manual step and without a key printed into logs.
- **Impact:**
  - **Additive for every existing route and role**, except the `/internal/v1/marketdata/*` payload shape (no consumer yet) and the `ai-readonly` rate.
  - **No migration:** `AI_READ` uses the existing `audit_log`.
  - **Tested by:** `TestRBAC_AIReadonlyOnlyReads` (every route × every method), `TestRBAC_Matrix`, `TestContract_API` (every documented status, evidence refs resolve to the same data, redaction, the 500-line truncation, `AI_READ` sampling, 429 with `Retry-After`), `TestReadOnly_AWriteFails`, `TestReadOnly_StatementTimeout`, `TestRef_RoundTripsEveryKind`, `TestWindowLogs_*`, `TestRedactor_*`, `TestInternal_IsUpToDate`, `TestLoad_AIRead` and `TestBootstrapAIKey`.

### ADR-014 / ADR-016 amendment — 06.03 — 2026-12-09
- **What:**
  - **Routes stay where `00E` §10 puts them:** ingest, search and reindex are `/ai/v1/knowledge/{ingest,search,reindex}`, not the task file's `POST /v1/kb/reindex`. Reindex keeps its `00E` meaning, re-embedding the stored chunks; a corpus sync is `POST /ai/v1/knowledge/ingest` with an empty body (or the CLI). The routes no longer answer 501.
  - **Hybrid retrieval:** `PgVectorRetriever` fuses two rankings by reciprocal rank: cosine similarity over pgvector and a lexical rank (Postgres full-text search on a generated, weighted `tsvector`; BM25 in the in-memory store). The master spec's FR-AI-04 names a "lexical fallback"; with `HashEmbedding` alone recall@3 on the seed set was 0.67, below the 0.8 bar, and the fused ranking reaches 0.83 in memory and 0.92 on pgvector. Equal scores share a rank, and ties are ordered by doc_id then chunk_index. MMR is not implemented.
  - **Corpus by link, not copy:** `kb/` holds the authored incident notes; `kb/sources.yaml` links `docs/runbooks/`, `docs/architecture/` and six `00E` sections, so the knowledge base cannot drift from them.
  - **Schema (Alembic `0002`):** `kb_documents.doc_type`, `kb_chunks.content_hash`, `kb_chunks.tsv`, `kb_ingest_runs` (`00E` §13). `content_hash` covers the embedded text (title, section, chunk), so a title change re-embeds and a tag change does not.
  - **Heading split:** a small splitter of our own that keeps text exactly; LangChain's `MarkdownHeaderTextSplitter` drops blank lines and indentation, which breaks code blocks. `RecursiveCharacterTextSplitter` still splits by size (800/100).
  - **New setting and dependencies:** `AI_KB_PATH`; `langchain-core`, `langchain-text-splitters`, `pyyaml` (`docs/decisions/versions.md`).
- **Why:** `00E` outranks the task file. Retrieval quality had to meet FR-AI-04 with the deterministic mock embedding, which has no notion of word importance; a lexical rank with IDF (BM25) or field weights (Postgres) supplies it, and still helps with live embeddings on exact identifiers (metric names, error codes).
- **Impact:** additive. No Go code, FlowForge route or table changes; `aiops` gains a migration. Tested by `test_kb_chunking.py`, `test_kb_ingest.py`, `test_kb_retriever.py` (recall@3 on the seed set), `test_kb_api.py` and `test_kb_integration.py` (the same on pgvector, recall included).

### ADR-016 amendment — 06.04 — 2026-12-09
- **What:**
  - **Tools (`aiops.tools`, `docs/architecture/ai-guardrails.md`):** twelve GET-only tools over `/internal/v1` (`FlowForgeClient`, whose only request method is GET and only for `/internal/v1` paths) and the knowledge base. `Toolbox.call` returns a `ToolResult` for every outcome and never raises, and LangChain `StructuredTool`s wrap the same calls (`content_and_artifact`).
  - **Guardrails:**
    - a per-node allow-list, `NODE_TOOLS`, that denies by default
    - id-format argument types, bounded windows, and no unknown fields
    - per-investigation budgets (calls, evidence bytes, wall time)
    - output bounds with markers
    - secret scrubbing on the AI side
    - `wrap_untrusted` with look-alike escaping (NFKC, format characters dropped), and `UNTRUSTED_DATA_RULE` for the system prompt
  - **Names from `00E`, not the task file:** the metric is `flowforge_ai_tool_calls_total{tool,outcome}` (`00E` §11), not `aiops_tool_calls_total{tool,result}`. The duration metric `flowforge_ai_tool_call_duration_seconds{tool}` is new (§11.1).
  - **`AI_MAX_TOOL_CALLS` default 25 → 12:** the task's `max_tool_calls=12`, which outranks FR-AI-05's "default 25" (`00C` §2.12). Nothing read the setting before.
  - **Evidence ref kind `kb:<doc_id>#<chunk_index>`** for knowledge-base chunks, which FlowForge does not resolve; 06.05 checks them against the retrieved chunks.
  - **Typed by hand from `internal.v1.yaml`:** the client has hand-written envelope models instead of a generated client, plus a test that every route a tool uses is a GET in the spec with its query parameters declared.
- **Why:** `00E` outranks the task file for names. A code generator would add a dependency and a generated tree for eleven GET routes whose `data` the tools pass through untyped anyway, and the spec test catches route drift. Errors as data and deny-by-default are what FR-AI-05 and FR-AI-11 need from the layer that 06.05 builds on.
- **Impact:** additive. No Go code, route or table changes. The only behaviour change is the unused `AI_MAX_TOOL_CALLS` default; `test_config.py` follows it. Tested by `test_tools_client.py`, `test_tools_guardrails.py` and `test_tools_tools.py`.

### ADR-014 / ADR-016 amendment — 06.05 — 2026-12-09
- **What:**
  - **Graph (`aiops.graph`, `docs/architecture/ai-investigation-graph.md`):** the v1.0 §11.5 nodes as a LangGraph `StateGraph` (`langgraph` 1.3.1) with conditional routing and at most 2 sufficiency retries. Evidence gathering is rule-driven: nodes call fixed tools through the 06.04 `Toolbox` and its per-node allow-list, and the model only analyses, judges sufficiency and proposes. `parse_request` uses rules, not the model.
  - **Result names from `00E`, not the task file:** `proposals` and `citations` (not `recommendations` and `kb_citations`), risk `medium` (not `med`). The task's other fields are added as compatible, optional fields (§10).
  - **`action_type` becomes a closed set:** `retry_task`, `replay_range`, `manual_check`, `scale_workers`, `none`. It was a free string in 06.01, when nothing produced results. `requires_approval` is `true` for every proposal, not only the write-capable ones.
  - **Validation is the Pydantic model:** `InvestigationResult` enforces the schema's rules plus the cross-references a JSON Schema cannot express (facts → evidence, hypotheses → facts, proposals → evidence). The JSON Schema is generated from it and published, rather than validated with a separate `jsonschema` library.
  - **Crash recovery by restart, not checkpoint:** an unfinished investigation is restarted from the beginning at startup (idempotent by `investigation_id`; `InvestigationStore.begin` refuses a finished one), instead of resuming a LangGraph checkpoint. This avoids `langgraph-checkpoint-postgres` and its tables, and the graph is deterministic given the same data and model answers. Each run's steps are recorded in `investigation_steps`.
  - **Runner and store:** `InvestigationRunner` runs investigations as asyncio tasks (at most 4 at once) in the service process. `InvestigationStore` gains `begin`, `add_step`, `finish` and `unfinished`. No migration: 06.01's tables already had the columns.
  - **Test transport:** the incident fixtures are served with `httpx.MockTransport`, as in 06.04, not `respx`.
- **Why:** `00E` outranks the task file for names. Fixed gathering keeps the model away from tool choice, which FR-AI-11 asks for and which makes every run reproducible in tests. A checkpointer would add a dependency and tables only to save the 10–20 GET calls that a restart repeats.
- **Impact:** additive for the API (the result gains optional fields, and `action_type` narrows from a string nothing produced). The Python dependency is `langgraph`. No Go code, FlowForge route or table changes. Tested by `test_graph_schema.py`, `test_graph_validate.py`, `test_graph_incidents.py`, `test_graph_api.py` and `test_db_integration.py`.

### ADR-015 / ADR-016 / ADR-020 amendment — 06.06 — 2026-12-10
- **What:**
  - **Reports in `investigations`, not a new `ai_reports` table:** the task file suggested `ai_reports` in a new migration; `00E §2` already has `investigations` (FlowForge-side record of AI results), so reports go there. Migration `0006_ai_approvals` adds only what approvals need: `proposal_index` and `requested_by`, a unique `(investigation_id, proposal_index)` that dedupes reprocessing, `manual_check` and `none` in the `action_type` check, and list indexes.
  - **Routes and names from `00E`:** `GET /api/v1/investigations[/{id}]` (not `/api/v1/ai/reports`); events `approval.requested|decided|executed` (not `approved`/`rejected`), with expiry recorded as `approval.decided` status `EXPIRED`; a failed execution is status `FAILED` (not `EXECUTION_FAILED`). The operator proxy `POST /api/v1/investigations` is not built.
  - **The report is stored by the API, in the completing transaction:** the worker returns the full report as the task result, and a `workerapi.ResultHook` (`approvals.Service.TaskResult`) stores it, creates the approval requests and their events, and keeps a slim result on the task. The worker stays a plain handler with no database access, and a redelivered completion stores nothing twice.
  - **Run status (00E §3.4 refined):** an `AI_INVESTIGATION` dependent never handles a failure; a failure it investigated makes the run `NEEDS_ATTENTION` instead of `FAILED`. `statemachine.TaskView` gains `Type`. The task file's "best-effort via `allow_failure`/`run_if`" is met by `run_if: on_failure` plus this rule.
  - **Execution is synchronous in the approve request,** detached from the client and bounded at 30 s, with conditional updates PENDING → APPROVED → EXECUTED|FAILED (ADR-020). Only refusals become FAILED: a transient error (database, deadline) or a crash leaves the request `APPROVED`, and approving it again after 60 s claims it (`UPDATE … WHERE status = 'APPROVED' AND decided_at < now − 60 s`) and executes it; the executor's state checks and the replay idempotency key make the second execution safe.
  - **`replay_range` runs as a workflow:** an approved replay starts `workflows/market-data-replay.yaml` (one `REPLAY_RANGE` task) with the approval id as idempotency key, because replays run only in workers (05.07). Its range is capped at 24 h; Kafka retention is checked by the task when it starts (`REPLAY_EXPIRED`), not before approval.
  - **The handler is registered only with `FF_AI_TOKEN`**, as the market-data handlers are only with `FF_MD_PG_DSN`, so a worker that cannot call the AI service never claims the task. The 05.10 placeholder and its code `AI_INVESTIGATION_UNAVAILABLE` are gone.
  - **A failed investigation fails the task** (`AI_INVESTIGATION_FAILED`, not retried, since a retry would get the same investigation), so the run is `FAILED`, not `NEEDS_ATTENTION` with nothing to approve.
  - **03.06 rerun amended:** a rerun replaces a succeeded `AI_INVESTIGATION` descendant too, so a task that fails again after an approved `retry_task` gets a new report instead of the stale one.
- **Why:** `00E` outranks the task file. Storing in the completing transaction makes report, requests and events atomic with the task's success. Without the run-status rule, a succeeded investigation would mark the run `SUCCEEDED` with its failure unremediated.
- **Impact:** additive schema (forward-only `0006`; migration pins move from 5 to 6). Behaviour change: a market-data run whose failure is investigated now ends `NEEDS_ATTENTION` (the 05.10 e2e test is updated). New routes, the `ResultHook` seam and `TaskView.Type`. Tested by `approvals_integration_test.go`, `aiinvestigation_test.go`, `rules_test.go`, the worker's `main_test.go` and the e2e `TestAIApproval_ProposalToRemediation`.

### ADR-015 / ADR-016 amendment — 06.07 — 2026-12-11
- **What:**
  - **Mock mode answers from the evidence:** with no recorded fixture for a prompt, `MockLLM` builds the `Analysis` and `Recommendations` answers from the prompt itself: a fact per FAILED or TIMED_OUT task of the run, citing the run's ref (the run summary is what shows the task's status), and a `retry_task` for each task such a fact names. Any other schema keeps the text fallback. The task file expected recorded fixtures; a live run's prompts carry run-specific ids and data, so recorded fixtures could never match them, and `AI_MODE=mock` investigations in Compose and the phase gate would end `failed`. The answers still go through the graph's validation, and they never name a cause.
  - **The eval scripts the model per incident:** mock mode plays each fixture's own `llm` turns (`ScriptedLLM`), so it measures the pipeline (tools, retrieval, validation, safety, injection), not a model; the report says so. Its knowledge base is the `kb/` corpus plus the fixture's documents, so retrieval recall@3 measures the real corpus.
  - **Labels live in the incident fixtures** (`labels`), next to the 06.05 golden `expect` block, instead of separate label files; 9 incidents are added (17 in all).
  - **No `eval_runs` rows:** the runner writes `eval_results.json`, and the committed `eval/baseline.json` plus `docs/testing/ai-eval-report.md` are the record. The table (06.01) stays for a later scheduled live evaluation.
  - **The phase gate runs only with `FF_E2E_AI_SERVICE=1`** (`make test-e2e-ai`, the nightly `ai-full-loop` job), because it needs uv and Python, which the regular e2e job does not install; the e2e harness gains `startCommand` to run a program by absolute path with arguments.
- **Why:** an honest mock mode cannot claim model quality, and the grounded fallback is the least code that lets the whole loop run without a provider key. Thresholds hold safety absolutely and quality within one incident of the baseline (docs/testing/ai-evaluation.md).
- **Impact:** additive. The 06.05 test that drove the schema-miss failure through `MockLLM` without fixtures now scripts the off-schema answers (`ScriptedLLM`), since `MockLLM` now answers. No Go production code, route or table changes. CI runs `make ai-eval` in the `aiops` job.

### ADR-015 / ADR-017 amendment — 07.01 — 2026-12-11
- **What:**
  - **`GET /api/v1/me`** (viewer) returns the calling key's `{key_id, name, role}`; recorded in `00E` §9 and the OpenAPI spec. The dashboard checks a typed key with it and builds its navigation from the role.
  - **The API key is kept in memory plus `sessionStorage`** (never `localStorage` or a cookie) and sent as a bearer header, also on the event stream, which is read with fetch rather than `EventSource`, since `EventSource` cannot send headers. The trade-off table is in `docs/architecture/web-ui.md`.
  - **Zustand holds the session alone** (the task names it); every other piece of server state stays in TanStack Query, as ADR-017 asks.
  - **No server `RESET` event exists**, so the client handles one if it arrives (`event: reset`), and after recovering from the polling fallback it treats the gap the same way: refetch every active query.
  - **Plain CSS instead of Tailwind**, and the definition's YAML view is a 30-line emitter that JSON-quotes every string, instead of a YAML dependency.
  - **Pins:** React Router 7, not 8 (8 needs React 19), and TypeScript 5.9, not 7 (`typescript-eslint` 8 and `openapi-typescript` 7 do not support it).
  - **CI:** the `web` job goes into `.github/workflows/go.yml`, the repository's one workflow; the task names `ci.yml`, which does not exist.
  - **The Playwright flow runs locally only** (`make failover-up web-e2e`), and only when `FF_WEB_E2E_KEY` is set, because it needs the whole control plane in Compose.
  - **The Vite dev proxy flushes an event stream's headers at once.** Node otherwise holds them until the first body byte, which can be the 15 s keep-alive. The API itself and nginx (`Dockerfile.web`) already send them straight away.
- **Why:** the task requires the dashboard to validate a key and show role-based navigation, and no route returned the caller's identity. The remaining items are the smallest choices that meet the task within the pinned stack.
- **Impact:** a compatible extension. One new route goes into the ACL table and the route-parity test (`TestACL_EveryRouteHasAnEntry`, `TestMe_*`); no route, schema or table changes otherwise.

### ADR-015 / ADR-017 amendment — 07.02 — 2026-12-11
- **What:**
  - **`GET /api/v1/marketdata/quality`** (viewer) runs the 05.09 quality check (`quality.Check` with its default thresholds and all-day trading hours) on one symbol's windows, at most 7 days, the last hour by default; 503 without market data. Recorded in `00E` §9 and the OpenAPI spec. The Market Data page's data-quality panel reads it; no route exposed the check before.
  - **`Attempt.fencing_token` on `/api/v1`** (optional in the schema). It is a sequence number, not a credential: completing or failing an attempt needs the worker key as well, so showing it to a viewer grants nothing. `/internal/v1` attempts omit it, because the 06.02 redactor masks every key containing `token` and the masked string would break the integer schema.
  - **Logs are polled, not streamed:** a running attempt's log is read again every 2 s from the last line held (`after_id`), because no `task.log` event exists; finished attempts are read once. The viewer keeps at most 100,000 lines per attempt and says so when it stops.
  - **Run actions send an `Idempotency-Key`**, one per confirmation. Only start-run honours the header today. A repeated pause or cancel returns the run unchanged; a repeated resume answers INVALID_STATE and a repeated retry or rerun 409, which the dialog shows. The header is there for when the API keeps keys on these routes too.
  - **Charts are plain SVG and HTML**, not a chart library: stat tiles, bars and an OHLC candle chart, with the dataviz reference palette's first two slots as `--series-1/2` (validated for colour-vision deficiency and contrast in both themes). Every chart has a text or table equivalent.
  - **The run page is its own chunk** (route-level `lazy`), so React Flow and dagre are not in the first load.
  - **The state-diff view** (`/debug/state-diff/:runId`) is routed in development builds only; Playwright reads its `data-match`.
  - **Env-gated end-to-end specs:** the chaos tests (leader and worker kill) need `FF_WEB_E2E_COMPOSE`, and the market-data spec needs a processor plus `FF_WEB_E2E_MD_PAUSE/RESUME`, because Compose runs no processor.
- **Why:** the task's quality panel and attempt timeline (with fencing tokens) need data no route returned; the rest are the smallest choices that meet the task within the pinned stack.
- **Impact:** a compatible extension: one new GET route (ACL table and route-parity test), one optional response field. No table, event or existing behaviour changes, except that worker and scheduler events now refresh the dashboard's cluster queries.

### ADR-015 / ADR-017 amendment — 07.03 — 2026-12-11
- **What:**
  - **`POST /api/v1/investigations`** (operator) is built as the operator proxy 06.06 left out. The API sends the request to the AI service with the `AI_INVESTIGATION` handler's client (`FF_AI_URL`, `FF_AI_TOKEN`, now API settings too; 503 without a token), records the investigation `pending` and answers 202 (400 when the AI service refuses the request, which a retry cannot fix). The investigation id is derived from caller, run and `Idempotency-Key`, so a retried request gets the same one. Every API replica runs a loop that every 5 s asks the AI service about up to 50 unfinished manual investigations and stores each finished one with the approval requests its proposals make, in one transaction guarded by `completed_at IS NULL`, so replicas and readers store it once; reading one investigation (`GET /investigations/{id}`) does the same, while a list only shows what is stored. Until then a read shows the AI service's status, so `Investigation.status` gains `pending` and `running`. An investigation still unfinished 30 minutes after it was requested (the AI service lost it or is down) is stored as `failed`. Without the loop, proposals would reach the inbox only when someone opened the report, and a list would wait on the AI service once per pending row (code review, 07.03).
  - **`GET /api/v1/attempts/{attempt_id}`** (viewer), so an evidence chip for an `attempt:` or `log:` ref can find its task and run. Of the task's two options (an `/api/v1/ai/evidence` proxy or direct links), the dashboard takes direct links to the pages that already show each record, which needed only this lookup.
  - **The AI result carries `mode`** (`mock` or `live`, stamped by the AI service when it stores a result), so the report can show its mode badge. This is a change in `services/aiops`, outside the task's file list. The new `docs/architecture/web-ui.md` text also left the knowledge base (`kb/sources.yaml` exclude), because adding it cost the 06.03 seed-set recall a query, as `ai-investigation-graph.md` did in 06.05.
  - **Event names follow `00E`:** the dashboard handles every `approval.*` event; 06.06 emits `approval.requested`, `approval.decided` and `approval.executed`, not the task file's `approval.approved` and `approval.rejected`.
  - **The UI gate runs on the Go e2e harness** (`make test-e2e-ui`), as 06.07's loop does, because Compose runs no market-data processor to stall.
  - **`axe-core`** is a new dev dependency, for the accessibility check in the page tests.
- **Why:** the task's manual investigation, evidence links and mode badge each need data or a route that did not exist; these are the smallest additions that provide them.
- **Impact:** two new routes (ACL table, route-parity and contract tests), a compatible status enum extension and one optional result field. No table changes; the `FinishInvestigation` query is new. A report written by the `AI_INVESTIGATION` task is stored exactly as before.

### ADR-018 amendment — 08.01 — 2026-12-11
- **What:**
  - **A run's trace is stored:** migration `0007_trace_context.sql` adds `workflow_runs.trace_context`, the W3C traceparent of the request that created the run. The claim query returns it, and the lease's existing `Task.traceparent` carries it to the worker, which continues the trace (`worker.execute`). Events keep the envelope's existing `trace`, which the relay copies to the Kafka header.
  - **The scheduler links, and its events carry the run's trace:** a scheduler pass is not part of any run, so `scheduler.tick` links to each run's trace instead of being a child of one; the events the pass records for a run carry that run's traceparent, so their `kafka.publish` spans land in the run's trace.
  - **Compose exports straight to Jaeger:** Jaeger v2 all-in-one (`jaegertracing/jaeger:2.23.0`, profile `observability`) takes OTLP itself (it is an OpenTelemetry Collector build), so no separate Collector container runs in development. `OTEL_EXPORTER_OTLP_ENDPOINT` keeps the Collector default for other deployments.
  - **`FF_OTEL_SAMPLER`** (a ratio, new `ratio` validation rule): parent-based; unset keeps every trace outside prod and 10% in prod. The AI service uses the SDK's standard `OTEL_*` variables instead, and OTLP over HTTP (port 4318), which keeps `grpcio` out of its image.
  - **Not traced:** the worker's `PollTask`, `Heartbeat`, `Register` and `Deregister` RPCs (a trace per long poll), idle scheduler passes, queries outside a trace, and model providers (a trace id is not sent to a third party). `kafka.consume` is not emitted: `processor.batch` covers consumption.
  - **Dropped spans** are counted when an export fails; the exporter does not retry, and spans the full queue drops are not counted.
  - **`github.com/go-openapi/jsonpointer` moves to v1.0.0**, required by `grpc-gateway/v2` (via the OTLP gRPC exporter); kin-openapi's tests and `make openapi-check` pass with it.
  - **Tests:** the cross-service check runs on the e2e harness against an OTLP receiver inside the test (`test/e2e/tracing_test.go`) rather than on a nightly Compose job; `make trace-demo` checks a Compose run's trace in Jaeger. Compose runs no market-data processor, so `flowforge-processor` spans are covered by a unit test only.
  - The task cites ADR-019; the observability stack is ADR-018.
- **Why:** each hop already had a place for a traceparent (the envelope, the lease, the Kafka header) except the run itself, whose creating request ends long before its tasks run.
- **Impact:** one additive, nullable column (runs created before it have no trace). New span-producing code paths are no-ops without a provider. No API or event contract changes.

### ADR-018 amendment — 08.02 — 2026-12-12
- **What:**
  - **The catalogue is `metrics/catalogue.yaml`**, checked by `internal/obs/catalogue`: the e2e test `TestMetricsCatalogue` (`make test-metrics`, CI job `metrics-audit`) runs the whole platform on Raft with Kafka, the processor and the real AI service, then scrapes every process. `scripts/ci/check-metrics.go` is the same check from the command line for any running services. A labelled Go vector appears only once a value is observed, so `seen_when` marks the four that a short run may not show (`flowforge_scheduler_queue_depth`, `flowforge_loop_errors_total`, `flowforge_cron_fires_total`, `flowforge_raft_leases_swept_total`).
  - **Four `00E` metrics had no code; they now exist where their facts are:** `flowforge_tasks_retried_total` (the scheduler, counted when a retry is dispatched), `flowforge_workers_registered` and `flowforge_worker_lease_expired_total` (the scheduler's recovery loop, the leader only; one new query, `CountActiveWorkers`), and `flowforge_task_duration_seconds{task_type}` on the **worker**, not the scheduler as `00E` listed it, because only the worker sees a handler run. Counters move after their transaction commits. `flowforge_ai_provider_calls_total` was registered by 06.01 but never counted; a wrapper around the providers now counts every call. The AI service turns off the client's `_created` series. The AI dashboard's approvals panel needed a metric `00E` did not list, so `flowforge_approvals_total{status}` (the API, counted after commit) was added.
  - **Dashboards are generated** by `internal/obs/dashboards` (Go, `make dashboards`), not hand-written: nine dashboards as JSON with sorted keys and no volatile ids. Its tests fail when a committed dashboard differs from the generator, or when any query, annotation, variable query or recording rule names a metric outside the catalogue (a token scan; Prometheus checks the syntax in the live smoke check). `scripts/ci/check-dashboards.go` regenerates (`-write`) and runs the live check (`make obs-smoke`).
  - **Compose:** Prometheus, Grafana, `kafka-exporter` and two `postgres-exporter`s join the `observability` profile, without `depends_on`, so each profile still starts alone. Prometheus scrapes `processor` and `producer` jobs that Compose does not run; they read `up = 0` there. The provisioning and scenario checks are a local script (`make obs-smoke`) rather than a CI job, as `make trace-demo` is for 08.01.
- **Why:** the task asks to reconcile the catalogue with the code by adding missing metrics in their owning packages; a generator makes the dashboards deterministic by construction and keeps nine of them reviewable.
- **Impact:** new metrics and one read-only query; no contract, schema or API changes. `00E` §6 gains three dev-only Compose settings, and §11 records the reconciliation.

### ADR-018 amendment — 08.03 — 2026-12-12
- **What:**
  - **Alerting:** 20 rules in `deploy/prometheus/alerts.yml`, severity `page` or `ticket` only, each with a runbook under `docs/runbooks/` (nine new ones). Prometheus evaluates every 15 s (was 30 s) and sends to Alertmanager (Compose, profile `observability`), which routes by severity to a logging webhook sink, inhibits scheduler and Raft leadership alerts behind `RaftQuorumLost`, and drops only the always-down `processor`/`producer` `ServiceDown` in Compose. Every alert is unit-tested firing and not firing with promtool (`make test-alerts`), and `TestAlertRules` checks severities, runbook links and that every expression uses catalogue metrics. Catalogue and rationale: `docs/architecture/alerting.md`.
  - **Leadership alerts wait 30 s, not the task's 15 s:** the 04.08 measurements put scheduler takeover at up to 13 s with the `00E` defaults, so 15 s would page on normal failovers.
  - **Metrics added for the alerts:** `flowforge_db_query_duration_seconds` and four `flowforge_db_pool_*` metrics (a pgx query tracer and pgxpool's own statistics, on the API, scheduler and processor), and `flowforge_approvals_pending` / `flowforge_approvals_oldest_pending_age_seconds` (the API, every 15 s, one read-only query). The oldest approval's age is the database's `now() - requested_at` (one clock; a TTL change cannot skew it), over the requests unexpired by the service's clock.
  - **The log contract is a schema:** `schemas/logs/log-line.schema.json`, checked by `internal/obs/logaudit`; the e2e test `TestLogAudit` (`make log-audit`, CI job `metrics-audit`) runs the whole platform with JSON logs and seeded fake secrets and audits every line, every trace id against the spans actually exported, and every seeded or real key's absence. `scripts/ci/check-logs` audits any log.
  - **What the audit fixed:** `logging.Err(nil)` adds no field (was `"err": null` on every service's `stopped` line); the AI service's uvicorn and library lines are JSON, its uvicorn access line (raw path and query) is replaced by its own `http request` line with the route pattern, and its lines carry `trace_id`/`span_id`.
- **Why:** NFR-OBS-03 and NFR-OBS-05 need alerts an operator can act on and logs a machine can check; a schema and an audit keep both true as the code changes.
- **Impact:** two Compose services (`alertmanager`, `alert-sink`), one dev-only setting (`FF_DEV_ALERTMANAGER_PORT`), seven metrics, one sqlc query; no API, event or database schema change. The AI eval's labels for four incidents also name the runbooks 08.03 added for them (see the 08.03 report).

### ADR-015 amendment — 09.01 — 2026-12-12
- **What:**
  - **TLS is opt-in per service, with the same three variables everywhere** (`FF_TLS_CERT`, `FF_TLS_KEY`, `FF_TLS_CA`; `config.TLS`). `FF_TLS_CLIENT_AUTH=require` makes the Raft peer transport, the Raft KV API and the API's worker gRPC demand a client certificate from `FF_TLS_CA` (mTLS). The REST API serves TLS but never asks for a client certificate: clients keep authenticating with API keys. `/metrics`, `/healthz` and `/readyz` stay plain HTTP on their own ports.
  - **The Raft trust boundary is the CA:** any certificate `FF_TLS_CA` signed is accepted as a peer and a KV client. There is no per-identity authorization inside the cluster (recorded as a residual risk in `docs/security/threat-model.md`).
  - **Production is `FF_ENV=prod`** (the existing enum value), not `production` as the task file says. With it, services refuse: the published dev keys, the built-in dev DSNs, DSNs without `sslmode=require|verify-ca|verify-full`, internal listeners and clients without TLS and `require`, and a worker without `FF_WORKER_TOKEN`. `FF_ALLOW_PLAINTEXT=true` lifts only the transport rules, for a network that already encrypts.
  - **Secrets from files:** any secret `X` may be given as `X_FILE`, in Go (`internal/config`) and in the AI service.
  - **Key rotation is a server operation:** `POST /api/v1/api-keys/{id}/rotate` (admin) creates a replacement with the same name, role and expiry and expires the old key after an overlap (default 1 h, at most 7 days); `flowforgectl api-keys rotate` calls it (the task names `keys rotate` in `keys.go`; the CLI's existing `api-keys` group in `commands.go` is used instead). `api_keys.last_used_at` (migration 0008) is written at most once a minute per key, on a cache miss.
  - **Lockout:** 10 wrong secrets for one key id from one address within 15 minutes give 429 until the window ends; every refused attempt, locked-out ones included, is audited as `denied`. Per API instance and in memory, like the rate limiter.
  - **Kafka SSL/SASL is configuration only:** the Compose broker stays plaintext, no production rule requires it, and no test runs a TLS broker.
  - **The secure Compose profile** (`docker-compose.secure.yml`) puts Raft, the API, schedulers, workers and the AI service on mTLS with a throwaway dev CA, and keeps `FF_ENV=dev`, the dev keys and plaintext Postgres, Kafka and metrics. Prometheus cannot scrape the API and the AI service under it.
  - **Scanning:** `.github/workflows/security.yml` (govulncheck, pip-audit, npm audit, gitleaks over the full history, trivy fs, a syft SBOM, and a self-test on a seeded vulnerable dependency). Exceptions live in `.security/allowlist.yaml` with a reason and an expiry at most 90 days ahead (pip-audit and trivy only), checked by `scripts/ci/allowlist`; `.gitleaks.toml` lists reviewed non-secrets. The Go toolchain moved to 1.27.5 and `golang.org/x/net` to v0.64.0 to clear reachable govulncheck findings.
- **Why:** the task asks for TLS everywhere with mTLS on internal links, production guards, rotation and scanning, while the dev profile stays plaintext; reusing the existing `FF_ENV` values and CLI groups keeps the contracts stable.
- **Impact:** one REST route (`rotate`), one response field (`APIKey.last_used_at`), one migration (0008), new settings in `00E` §6 (`FF_TLS_*`, `FF_ALLOW_PLAINTEXT`, `FF_KAFKA_TLS_CA`, `FF_KAFKA_SASL_*`, `AI_FLOWFORGE_CA`, the `_FILE` convention); `flowforgectl` also reads `FF_TLS_CA`. No event or Raft protocol change.

### ADR-013 / ADR-019 amendment — 09.02 — 2026-12-13
- **What:**
  - **One Dockerfile for the Go services:** `deploy/docker/Dockerfile.service` with `SERVICE=<cmd>` builds the API, scheduler, worker, processor, producer, migrate and `flowforgectl` images, instead of the seven files `Dockerfile.{api,scheduler,worker,processor,producer}` the task lists; `Dockerfile.raft`, `Dockerfile.aiops` and `Dockerfile.web` stay separate. Every image is multi-stage, pins its bases by tag and digest, stamps `VERSION` and `COMMIT`, runs as a non-root UID and has a `HEALTHCHECK`. Distroless images have no shell or curl, so the Go images carry `flowforge-healthcheck` (`cmd/flowforge-healthcheck`: GET `FF_HEALTH_URL`, exit 0 only on a 2xx, `https://` verified against `FF_TLS_CA`).
  - **Compose profiles:** `core` (Postgres, TimescaleDB, both migrations, a local-mode API and scheduler, two workers; no Kafka, no Raft), `ha` (the Raft-coordinated control plane of 04.07), `streaming`, `producer`, `ai`, `ui`, `observability`, `full` (= `ha` + `streaming` + `ai` + `ui` + `observability`), and `raft` (only `raft-1..3`, for the Raft tests). **`core` and `ha` are alternatives, not layers:** a local scheduler and Raft schedulers must not share a database, so each profile carries its own API (both answer as `flowforge-api`, both publish 8080, so starting both fails on the port). The task's wording (`ha` = scheduler×3, raft×3 on top of `core`) would run two coordination modes at once.
  - **Third-party services get healthchecks too:** Prometheus, Alertmanager, Grafana, Jaeger, the alert sink and the exporters are probed with the `wget` their images carry; `kafka-exporter` runs only in `full`, the one profile that always has Kafka (alone it crash-loops).
  - **The producer is on demand** (profile `producer`): workflows publish their own batches (`GENERATE_TICKS`), so `streaming` runs without it.
  - **`make dev-up` still starts only the databases and Kafka:** host-run services, `make migrate-up`, `scripts/demo/market-data.sh` and the fresh-clone check (`make dev-up test`) rely on that, and a containerized API would take port 8080. The whole stack is `make stack-up STACK=…`; `make demo` starts `full`. `make dev-down` and `dev-reset` now act on every profile.
  - **Hardening in Compose:** FlowForge containers run `read_only` with a tmpfs `/tmp`, `no-new-privileges` and no capabilities, each with a `mem_limit`; one-shot jobs (`flowforge-migrate`, `flowforge-migrate-md`, `kafka-topics`, `ai-init`) gate their dependants with `service_completed_successfully`. The dashboard's nginx resolves the API per request (`FF_WEB_RESOLVER`), so it starts before the API.
  - **Scanning:** `.github/workflows/images.yml` lints the Dockerfiles with hadolint, validates every profile's Compose config, builds every image, checks non-root and `HEALTHCHECK`, reports sizes, scans each image with trivy and boots `core` and `ui`. A high or critical finding fails it when a fixed package exists (exceptions in `.security/allowlist.yaml`); one with no fix published yet is skipped (`--ignore-unfixed`), because no rebuild can remove it, and the weekly run fails once a fix ships. The AI service and dashboard images upgrade their OS packages at build time, and the AI service moved from `python:3.12.14-slim-bookworm` to `-slim-trixie` (99 high or critical OS findings down to 47 unfixed, 0 critical). hadolint is GPL-3.0: it runs only as a CI tool image, never linked or shipped, which `00C`'s licence rule (about dependencies) does not cover; it is named by the task.
  - **Kafka in Compose stays plaintext** (as 09.01 recorded); the scheduler's outbox relay stays on the `log` publisher in Compose, since `ha` alone has no Kafka.
- **Why:** the task asks for profiles that each boot healthy on their own, one-command demo, and pinned, scanned, non-root images; the alternatives above keep coordination modes from mixing and keep host development and the test suites unchanged.
- **Impact:** no API, schema, event or Raft change. New tooling settings in `00E` §6 (`FF_HEALTH_URL`, `FF_WEB_RESOLVER`, `FF_DEV_WEB_PORT`, `FF_VERSION`/`FF_COMMIT`, `FF_DEMO_SKIP_UP`, `FF_CLONE_URL`/`FF_CLONE_REF`). Callers of `--profile core --profile raft` (failover, secure override, runbooks) now use `--profile ha`.

### ADR-019 amendment — 09.03 — 2026-12-13
- **What:**
  - **Where the load scenarios live:** the twelve scenarios are Go tests in `test/e2e/load_*_test.go` with the build tags `e2e,load`, on the e2e harness (its process supervision, containers and API client), not a separate program under `test/load/`. `test/load` holds the reusable parts: the open-loop generator (`Open`), the exact recorder (`Recorder`), the result files (`File`, `Run`, `Save`) and the settings (`FromEnv`), unit-tested in `make test`. With the `load` tag the harness builds the binaries without `-race` (`buildFlags`), so the numbers are the shipped binaries'.
  - **Exact percentiles instead of HDR histograms:** every sample is kept and quantiles are nearest-rank (`Recorder.Quantile`, SQL `percentile_disc`). A rep has at most a few hundred thousand samples, so this is cheaper than a histogram and has no bucket error. Coordinated omission is avoided as the task asks, by a schedule of arrivals with latency from each arrival's intended start.
  - **Shipped timings, not the e2e suite's:** the scenarios set the `00E` §6 defaults (500 ms tick, 15 s lease, 5 s heartbeat, 10 s/3 s leader lease) and 4 slots per worker, as Compose runs.
  - **No k6:** the API scenarios (L3) use the same Go generator as the rest. L2's fake workers are FlowForge's real worker runtime and gRPC client in-process, with the noop handler.
  - **Two scenarios beyond L1–L8:** WL measures §6.1's worker-loss reassignment, and L5 is split into L5a (5,000 events/s live, freshness) and L5b (the 1,000,000-event backlog: the processor's capacity, then a replay by a new consumer group with the aggregates compared by digest).
  - **Profiling:** `FF_PPROF_ENABLED` (default `false`) serves `net/http/pprof` on each service's HTTP listener; the config loader refuses `true` when `FF_ENV=prod` (rule `false_in_prod`). `make profile-engine` and `make profile-stream` capture 20 s CPU profiles (under the 30 s write timeout) and heap profiles.
  - **Validity:** a rep is not valid when its generator achieved under 95 % of the offered rate or fell more than 1 s behind its schedule (`load.MaxLag`); shorter lags already count against the system.
  - **Validity, sleep:** a rep during which the host slept (wall clock ahead of the monotonic clock by over 1 s, `load.Slept`) is not valid: on macOS the monotonic clock and Docker's VM stop during sleep. `run-all.sh` runs under `caffeinate` where it exists.
  - **Overload as latency in L6a:** L6a records a failed Raft call with its time to fail instead of invalidating the rep (elsewhere a failed request means not valid), and adds a 25 writes/s variant inside capacity; §6.1 is judged on the 200/s variant (`where` in `scripts/bench/report.go`). L5a likewise adds a 6-decode/6-persist-worker variant to show what limits it; §6.1 is judged on the shipped worker counts.
  - **One clock per interval:** server-side intervals use Postgres's clock, except L4's `published_at`, which the relay stamps on the host: L4 measures the host–VM clock offset and corrects for it (`clock_offset_ms`).
  - **CI runs the scenarios, never gates on their numbers:** `make bench-smoke` (seconds per scenario) in the `bench-smoke` job keeps them from rotting; shared runners are too noisy for thresholds.
- **Why:** reusing the e2e harness keeps one way to start and supervise FlowForge in tests; exact quantiles are simpler and more precise at this sample count; and the shipped timings are what §6.1's targets are stated against.
- **Impact:** one new setting for every service, `FF_PPROF_ENABLED` (`00E` §6, `.env.example`, `docs/configuration.md`); tooling settings `FF_BENCH_*`. No API, schema, event or Raft change.

### ADR-019 amendment — 09.04 — 2026-12-14
- **What:**
  - **No Toxiproxy:** network faults (Postgres cut or slowed, a worker cut from the API) go through the existing `internal/testutil.Proxy` (`Cut`, `SetLatency`; it gains an `Addr` accessor). It covers the two network faults the matrix needs without a new dependency or container. Process faults are SIGKILL, SIGSTOP and SIGTERM on the e2e harness's subprocesses and `docker pause` of Postgres; container-level Raft faults stay in the 04.08 suite.
  - **Where the scenarios live:** the harness types are in `test/chaos` (scenario runner, timeline, results) and `test/chaos/invariants` (I1–I7, pure checks plus a loader). The scenarios themselves are `test/e2e/chaos_*_test.go` under the build tags `e2e && chaos`, because they need the e2e harness, whose helpers live in `_test` files. The disk-full scenario is X6 in the in-process Raft fault suite, the only place a node's storage can be made to fail.
  - **Kafka down** is the scheduler pointed at a closed broker port and restarted with the real one, as `TestKafkaOutageDoesNotAffectWorkflows` does; pausing the shared broker container would disturb other tests.
  - **Two new settings for graceful shutdown (NFR-REL-02):** `FF_API_SHUTDOWN_DELAY` (default `0s`): on SIGTERM the API answers `/readyz` 503 at once and keeps serving for the delay, so a load balancer stops sending before the listener closes. `FF_WORKER_SHUTDOWN_POLICY` (`drain`, the default and the previous behavior, or `abandon`): `abandon` hands running attempts back at once as retryable `WORKER_SHUTDOWN` instead of waiting out `FF_WORKER_SHUTDOWN_GRACE`.
  - **One consolidated report:** `scripts/chaos -matrix docs/testing/fault-matrix.json` renders `docs/testing/fault-report.md`. Each row is judged on the scenarios that prove it, read from the committed results of the chaos (09.04), Raft (04.08) and streaming (05.10) suites. Rows proven elsewhere (the 03.09 gate, the AI service's pytest) cite those tests and are marked "cited", never "pass". A matrix entry naming a scenario without a result is an error.
  - **Combined scenario IDs are `CB1`–`CB5`,** since the Raft suite already uses `C1`–`C8` for its container scenarios.
- **Why:** the proxy and the e2e harness are already proven in 03.09, 04.07 and 05.10; a second fault mechanism would add a container and a dependency without a fault the matrix needs.
- **Impact:** two new settings (`00E` §6, `.env.example`, `docs/configuration.md`); the API's readiness answers 503 during its shutdown delay; no API, schema, event or Raft change.

### ADR-018 / ADR-019 amendment — 09.05 — 2026-12-28
- **What:**
  - **Generated docs, checked for drift:** `scripts/docs` renders three references from their sources: the configuration reference in `docs/operations.md` (from the `internal/config` structs), the metrics table in `docs/architecture/observability.md` (from `metrics/catalogue.yaml`) and `docs/api/grpc.md` (from a `buf build` image of `proto/`). Each owns a marked section of a hand-written page, or the whole file. `make docs-check` (CI workflow `docs`) fails when any differs from its source, when a runbook lacks a section or its alerts, when the ADR index of `docs/architecture/overview.md` differs from this file, or when the docs name a make target that does not exist.
  - **gRPC reference without `buf generate` plugins:** `buf` has no built-in docs generator, and `protoc-gen-doc` would be a new toolchain dependency. The renderer reads the descriptor set `buf build` already produces, with its source comments.
  - **The rendered OpenAPI HTML is not committed:** `make docs-api` builds it with Redoc (`redocly/cli`, digest pinned) and the `docs` workflow keeps it as the `api-reference` artifact. A committed copy would be a large generated file, kept in step by hand.
  - **Runbooks:** each has the seven sections Symptoms, Impact, Diagnosis, Mitigation, Verification, Escalation and Related alerts, in that order, and its Related alerts are exactly the alerts whose `runbook_url` points at it (`TestRunbooks_Complete`). Several of the task's topics are covered by existing runbooks under their 08.03 names; `docs/runbooks/README.md` maps each topic to its file. Three runbooks are new: `kafka-broker-outage.md`, `stuck-workflow.md`, `cert-key-rotation.md`. The index is excluded from the AI knowledge base (`kb/sources.yaml`), since it holds no procedure.
  - **Backup and restore** (`scripts/ops`, `make backup`/`restore`/`backup-restore-check`, nightly after the demo): `pg_dump -Fc` of the three databases (TimescaleDB with `timescaledb_pre_restore`/`post_restore`), then a `tar` of each Raft node's data directory with that node stopped, one at a time. Postgres is dumped before Raft is copied, so the restored epoch counter is never behind `cluster_state.epoch`. Kafka is not backed up: unpublished events are in the outbox.
  - **Alertmanager drops `ServiceDown` only for `producer` in Compose,** no longer for `processor`: since 09.02 the processor runs in the `streaming` and `full` profiles, and the 08.03 rule written before that would have hidden its outage.
- **Why:** documentation generated from code and checked in CI cannot drift; the commands in runbooks and guides are the ones scripts and tests run.
- **Impact:** a `docs` CI workflow; three CI-only tool images (lychee, mermaid-cli, Redoc), recorded in `docs/decisions/versions.md`; one Alertmanager route narrowed; Compose's `kafka-exporter` waits for a healthy Kafka (it raced the broker's start and could fail `make demo`'s `up --wait`); `restore.sh` takes `FF_RESTORE_RESTART=0` (a script option, not a service setting); no API, schema, event or service configuration change.

### ADR-003 / ADR-019 amendment — 09.06 — 2026-12-29
- **What:** Kustomize manifests under `deploy/k8s` (optional, `NFR-DEP-03`): a production-style base, overlays `dev` (kind) and `prod-example`. No Helm.
  - **Raft as a StatefulSet:** pod ordinal N is node N+1 (etcd Raft has no node 0). An init container (the `curlimages/curl` image Compose already pins, now by digest) writes `FF_RAFT_NODE_ID` into the file `FF_CONFIG_FILE` names, because the distroless image has no shell and env cannot do arithmetic. No code change. The peers are the headless Service's stable names with `publishNotReadyAddresses`; `podManagementPolicy: Parallel`; PDB `maxUnavailable: 1`. Membership stays static (`FR-RAFT-11` not implemented).
  - **Schedulers elect through Raft only** (ADR-003), never Kubernetes leader election; three replicas, all ready (followers pass `/readyz`), so rolling updates proceed.
  - **One Secret per service** (`api-secrets`, `scheduler-secrets`, …) so each pod sees only its own, and dev and prod differ in content, not in manifests; the worker's API key is a separate Secret (`worker-token`) because only the running API can issue it.
  - **Backing stores are not re-implemented:** the base expects external Postgres, TimescaleDB and Kafka; only `overlays/dev` runs dev-only single pods of them (as Compose does), under Pod Security `baseline`. The base namespace enforces `restricted`.
  - **TLS in prod-example** mirrors `docker-compose.secure.yml`: a certificate Secret per service, HTTPS probes on the API (it never asks for a client certificate), exec probes presenting the pod's certificate on `ai-ops` (it requires one).
  - **Validation:** `make k8s-validate` (kustomize build, kubeconform strict against Kubernetes 1.37.0, byte-for-byte checks of the two files the manifests copy) and `make k8s-dry-run` (server dry-run on kind) in the `k8s` CI workflow; `make k8s-smoke` deploys `dev` on kind and runs a workflow before and while the Raft leader's pod is killed.
- **Why:** the Compose topology as Kubernetes objects without changing a service: every setting already existed (config file, env, `X_FILE` secrets, health endpoints).
- **Impact:** new files only (`deploy/k8s/**`, `docs/guides/kubernetes.md`, `.github/workflows/k8s.yml`), Makefile targets `k8s-tools`, `k8s-validate`, `k8s-dry-run`, `k8s-smoke`, `k8s-down`, tooling env `FF_K8S_*` (00E §6); tools kustomize, kubeconform, kind and the `kindest/node` image pinned in `docs/decisions/versions.md`. No API, schema, event, service configuration or behavior change.

### ADR-019 amendment — 10.01 — 2026-12-29
- **What:**
  - **Release validation is tooling, not architecture:** `scripts/ci/traceability.go` checks `docs/traceability.md` against the master spec's requirement table (`make traceability-check`, and `go test ./scripts/ci/`, which runs it on the repository); `make verify-all` runs every gate in order and records each one's duration in `tmp/verify-all/summary.md`.
  - **Migration upgrade tests** live in `test/migrations` (the task names `tests/`; the repository's suites are under `test/`): one fixture per phase that changed a schema, applied at its version, then upgraded to the release; rows and the resulting schema must match a fresh install. A static test fails on any destructive statement in an Up section (NFR-DEV-03).
  - **Backup and restore are stricter than 09.05 left them:** a backup copies all three Raft nodes or none and is complete only with `taken-at`; a restore refuses anything else, reads every dump before dropping a database, and fails on a marketdata statement it could not restore.
- **Why:** the release has to show every requirement's evidence and every gate's result; the backup changes close defects found in the 09.06 review (a partial Raft restore lets a node with a newer log win the election).
- **Impact:** new Makefile targets `traceability`, `traceability-check`, `fault-smoke`, `verify-all`; no service, API, schema, event or Raft change.

## Final status (10.01)

Every ADR is **Accepted** at v1.0.0; none is superseded. Amendments refine an ADR within its decision; the tasks that amended each are listed (sections above).

| ADR | Decision | Status | Amended by |
|---|---|---|---|
| ADR-001 | Go core, single Go module, monorepo | Accepted | — |
| ADR-002 | Use the etcd Raft library (`go.etcd.io/raft/v3`), own the state machine | Accepted | 04.06 |
| ADR-003 | Authority split: Postgres owns state; Raft owns coordination; fencing guarantees safety | Accepted | 04.05, 04.07, 09.06 |
| ADR-004 | Pull-based dispatch with Postgres `SKIP LOCKED` claims | Accepted | 03.01, 03.02, 03.03 |
| ADR-005 | Deterministic Raft FSM; leader-evaluated lease expiry | Accepted | 04.04, 04.05, 04.07 |
| ADR-006 | KV API: CAS, small Txn, TTL leases, counters, ReadIndex reads | Accepted | 04.04 |
| ADR-007 | At-least-once execution + idempotency + fencing; never claim exactly-once | Accepted | 03.03, 03.04, 03.05, 03.08, 03.09 |
| ADR-008 | Acyclic definitions; conditional edges and remediation rerun instead of loops | Accepted | 02.01, 03.06, 05.10 |
| ADR-009 | Transactional outbox for event publication | Accepted | 03.07, 05.08 |
| ADR-010 | Kafka via franz-go (KRaft); JSON envelopes with JSON Schema; no schema registry | Accepted | 05.01, 05.03 |
| ADR-011 | Stream correctness: persisted dedupe, recompute-from-ticks, commit-after-write | Accepted | 05.02, 05.05, 05.06 |
| ADR-012 | Processor is a long-running service; workflow tasks are bounded controllers | Accepted | 05.04, 05.07, 05.10 |
| ADR-013 | Two Postgres-family instances, three logical databases | Accepted | 01.02, 09.02 |
| ADR-014 | Data access: pgx v5 + sqlc; migrations: goose | Accepted | 02.01, 06.01, 06.03, 06.05 |
| ADR-015 | AuthN/Z: hashed API keys, RBAC roles, service tokens, audit log | Accepted | 02.04, 02.05, 05.09, 06.02, 06.06, 06.07, 07.01, 07.02, 07.03, 09.01 |
| ADR-016 | AI boundary: read-only tools over FlowForge API; FlowForge owns approvals and execution | Accepted | 05.09, 06.01, 06.02, 06.03, 06.04, 06.05, 06.06, 06.07 |
| ADR-017 | Frontend stack and contract generation | Accepted | 02.04, 07.01, 07.02, 07.03 |
| ADR-018 | Observability stack: Prometheus + Grafana + OTel Collector + Jaeger; logs in `task_logs` | Accepted | 08.01, 08.02, 08.03, 09.05 |
| ADR-019 | Testing approach: testcontainers, Porcupine, Toxiproxy, deterministic fakes | Accepted | 01.02, 04.06, 04.08, 09.02, 09.03, 09.04, 09.05, 09.06, 10.01 |
| ADR-020 | State machines as pure functions + conditional SQL | Accepted | 03.02, 03.05, 03.06, 06.06 |
| ADR-021 | Time and clock policy | Accepted | 03.04 |
