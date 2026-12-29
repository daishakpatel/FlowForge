# Architecture overview

FlowForge runs workflows (DAGs of tasks) on a pool of workers, with a Raft-coordinated control
plane, a Kafka and TimescaleDB market-data pipeline, and an AI copilot that investigates failures
and proposes recovery actions an operator approves. This page is the map: the components, who owns
what, how data flows, and what happens when something fails. Each component's page is linked from
the [index](#component-documents) below; the decisions behind it are the [ADRs](#architecture-decisions).

## Components

```mermaid
flowchart LR
  subgraph clients[Clients]
    ui[web dashboard]
    cli[flowforgectl / curl]
  end
  subgraph control[Control plane]
    api[flowforge-api<br/>REST, SSE, worker gRPC]
    sched[flowforge-scheduler ×3<br/>one leader]
    raft[(flowforge-raft ×3<br/>KV: leader key, epochs, leases)]
  end
  workers[flowforge-worker ×N<br/>task handlers]
  pg[(Postgres<br/>flowforge: state, outbox)]
  kafka[(Kafka<br/>flowforge.workflow-events, market.ticks)]
  subgraph md[Market data]
    producer[flowforge-producer]
    processor[flowforge-processor]
    ts[(TimescaleDB<br/>marketdata)]
  end
  subgraph ai[AI plane]
    aiops[ai-ops<br/>investigation graph]
    aidb[(Postgres<br/>aiops: reports, KB)]
  end
  ui --> api
  cli --> api
  api --> pg
  sched --> pg
  sched -- campaign, epoch --> raft
  api -- worker leases --> raft
  workers -- poll, report, heartbeat --> api
  sched -- outbox relay --> kafka
  producer --> kafka --> processor --> ts
  workers -- market-data tasks --> ts
  workers -- AI_INVESTIGATION --> aiops
  aiops -- read-only API --> api
  aiops --> aidb
```

| Component | Role | State it owns | Page |
|---|---|---|---|
| `flowforge-api` | REST API, SSE event stream, the worker gRPC API (claim, heartbeat, report), approvals | none in memory; writes Postgres | [`worker-protocol.md`](worker-protocol.md), [`events.md`](events.md), [`ai-approvals.md`](ai-approvals.md) |
| `flowforge-scheduler` | Promotes ready tasks, queues them, finishes runs; retries, timeouts, recovery; cron; the outbox relay; retention. Several run, one leads | none | [`scheduler.md`](scheduler.md), [`recovery.md`](recovery.md), [`cron.md`](cron.md) |
| `flowforge-worker` | Claims tasks for its queues and runs the built-in handlers; heartbeats its lease | none | [`handlers.md`](handlers.md) |
| `flowforge-raft` | 3-node Raft KV: CAS, leases, counters, linearizable reads | coordination keys | [`raft-node.md`](raft-node.md), [`raft-fsm.md`](raft-fsm.md), [`raft-kv-api.md`](raft-kv-api.md) |
| Postgres `flowforge` | Definitions, runs, tasks, attempts, events, outbox, logs, API keys, audit | all workflow state | [`persistence.md`](persistence.md), [`database.md`](database.md) |
| Kafka | Workflow events and market ticks; dead letters | events in flight | [`event-publishing.md`](event-publishing.md), [`event-schemas.md`](event-schemas.md) |
| `flowforge-producer`, `flowforge-processor` | Synthetic or file ticks in; validated, deduped ticks and OHLCV/VWAP windows out | none (TimescaleDB holds it) | [`stream-processor.md`](stream-processor.md), [`stream-aggregation.md`](stream-aggregation.md) |
| TimescaleDB `marketdata` | Ticks, aggregates, ingest state | market data | [`market-data-math.md`](market-data-math.md) |
| `ai-ops` (Python) | Investigates a failed run with read-only tools and its knowledge base; writes an evidence-grounded report with proposals | reports, KB | [`ai-service.md`](ai-service.md), [`ai-investigation-graph.md`](ai-investigation-graph.md) |
| `web` | The dashboard: runs and their graph, logs, workers, cluster, market data, AI reports and approvals | the API key, in the browser | [`web-ui.md`](web-ui.md) |
| Prometheus, Grafana, Jaeger, Alertmanager | Metrics, dashboards, traces, alerts | their own | [`observability.md`](observability.md), [`tracing.md`](tracing.md), [`alerting.md`](alerting.md) |

## Who owns what

The authority split (ADR-003) is the core of the design:

- **Postgres owns state.** Every run, task and attempt, and every transition, is a conditional
  update in a Postgres transaction (ADR-020). Nothing that matters lives only in memory, so any
  process can die at any point.
- **Raft owns coordination.** Which scheduler leads, the epoch of its term, and whether a worker's
  lease is alive. It never holds workflow state.
- **Fencing makes the split safe.** A new scheduler leader raises `cluster_state.epoch` in
  Postgres before acting, and every scheduler transaction asserts its epoch, so a deposed leader's
  late write is rejected. Each attempt carries a fencing token, so a lost worker's late report is
  rejected (`STALE_ATTEMPT`). See [`leadership-and-fencing.md`](leadership-and-fencing.md).
- **Kafka carries copies.** Events are written to the outbox in the same transaction as the state
  change and published afterwards (ADR-009), so Kafka can be down without losing or reordering
  state.
- **The AI service only advises** (ADR-016). It reads through the internal read API with a
  read-only key; FlowForge executes a proposal only after an operator approves it.

Local mode (`FF_COORDINATION=local`) runs one scheduler at epoch 0 and keeps worker liveness in
Postgres, with no Raft; switching to Raft mode is one-way.

## Data flows

**A workflow run.** A client registers a definition (validated as an acyclic graph) and starts a
run (`POST /workflows/{id}/runs`, idempotent with a key). The leading scheduler promotes tasks whose
dependencies finished and whose `run_if` holds, and queues them within the run's and the queue's
limits. A worker claims a task with `SKIP LOCKED` (ADR-004), runs its handler with a deadline,
heartbeats, and reports success or failure; the API records the attempt and wakes the scheduler.
Failures are retried with backoff; the run follows its `on_failure` policy when attempts run out.
See [`workflow-semantics.md`](workflow-semantics.md) and [`run-control.md`](run-control.md).

**Events.** Each transition writes an event row and an outbox row in its transaction. The SSE
stream serves events from Postgres; the scheduler's relay publishes the outbox to Kafka at least
once, in order per run. See [`events.md`](events.md).

**Market data.** The producer publishes ticks to `market.ticks`; the processor validates and
dedupes them, stores them in TimescaleDB, and recomputes the affected windows and indicators,
committing Kafka offsets only after the write (ADR-011). Invalid and too-late ticks go to
`market.invalid`. The `market-data-hourly` workflow drives a pipeline run end to end and checks the
result. See [`marketdata-workflow.md`](marketdata-workflow.md).

**An incident.** A task that runs out of attempts can trigger an `AI_INVESTIGATION` task: the AI
service gathers evidence (the run, attempts, logs, workers, lag, pipeline metrics, the runbooks) and
writes a report with hypotheses and proposed actions. The run becomes `NEEDS_ATTENTION`; an
operator approves or rejects each proposal, and FlowForge executes the approved ones. See
[`ai-approvals.md`](ai-approvals.md).

## Failure semantics

What each failure does, and how the system recovers. Every row is exercised by a test; the
consolidated matrix with the observed results is [`fault-report.md`](../testing/fault-report.md).

| Failure | Effect while it lasts | Recovery | Runbook |
|---|---|---|---|
| A worker dies mid-task | Its attempts stop | Its lease expires (TTL + 2 recovery ticks); attempts are abandoned and retried elsewhere; a late report is rejected | [`worker-unavailable.md`](../runbooks/worker-unavailable.md) |
| The leading scheduler dies or stalls | No promotions or run completions; running tasks continue | Another scheduler wins the next epoch and continues; the old leader's writes are fenced | [`scheduler-failover.md`](../runbooks/scheduler-failover.md) |
| One Raft node lost | None (2 of 3 keep the quorum) | The node catches up from its peers or a snapshot | [`raft-commit-lag.md`](../runbooks/raft-commit-lag.md) |
| Raft quorum lost | No leader election, no lease decisions; workers are never declared lost (fail safe) | Resumes when a majority is back | [`raft-quorum-loss.md`](../runbooks/raft-quorum-loss.md) |
| Postgres down or slow | No progress; services' readiness fails | Loops retry and resume where they stopped; no state is lost | [`database.md`](../runbooks/database.md) |
| Kafka down | Events wait in the outbox; market data pauses; workflows continue | The relay drains the outbox; the processor resumes from committed offsets | [`kafka-broker-outage.md`](../runbooks/kafka-broker-outage.md) |
| The processor crashes | Ticks wait in Kafka | Resumes from the last committed offset; reprocessing is idempotent | [`stream-lag.md`](../runbooks/stream-lag.md) |
| The AI service down | Investigations fail with `AI_UNAVAILABLE`; workflows unaffected | Rerun the investigation | [`ai-service-down.md`](../runbooks/ai-service-down.md) |
| SIGTERM to any service | API: readiness fails, then in-flight requests drain. Worker: drains or abandons per policy. Processor: commits what is stored | A restart continues | [`chaos-method.md`](../testing/chaos-method.md) |

Execution is at least once, never exactly once (ADR-007): handlers must be idempotent. The full list
of what FlowForge does not guarantee is [`limitations.md`](../limitations.md).

## Component documents

| Area | Documents |
|---|---|
| Workflow model | [`workflow-semantics.md`](workflow-semantics.md), [`templating-and-rerun.md`](templating-and-rerun.md), [`run-control.md`](run-control.md), [`cron.md`](cron.md) |
| Execution | [`scheduler.md`](scheduler.md), [`worker-protocol.md`](worker-protocol.md), [`handlers.md`](handlers.md), [`recovery.md`](recovery.md) |
| State and events | [`persistence.md`](persistence.md), [`database.md`](database.md), [`events.md`](events.md), [`event-publishing.md`](event-publishing.md), [`event-schemas.md`](event-schemas.md) |
| Coordination | [`raft-storage.md`](raft-storage.md), [`raft-node.md`](raft-node.md), [`raft-fsm.md`](raft-fsm.md), [`raft-kv-api.md`](raft-kv-api.md), [`raft-operations.md`](raft-operations.md), [`coordination.md`](coordination.md), [`leadership-and-fencing.md`](leadership-and-fencing.md) |
| Market data | [`market-data-math.md`](market-data-math.md), [`market-data-generator.md`](market-data-generator.md), [`stream-processor.md`](stream-processor.md), [`stream-backpressure.md`](stream-backpressure.md), [`stream-aggregation.md`](stream-aggregation.md), [`marketdata-workflow.md`](marketdata-workflow.md) |
| AI plane | [`ai-service.md`](ai-service.md), [`ai-kb.md`](ai-kb.md), [`ai-guardrails.md`](ai-guardrails.md), [`ai-investigation-graph.md`](ai-investigation-graph.md), [`ai-approvals.md`](ai-approvals.md) |
| Interface and operations | [`web-ui.md`](web-ui.md), [`cross-cutting.md`](cross-cutting.md), [`observability.md`](observability.md), [`tracing.md`](tracing.md), [`alerting.md`](alerting.md) |
| Elsewhere | [API](../api/README.md), [gRPC reference](../api/grpc.md), [security](../security/hardening.md), [operations](../operations.md), [testing](../testing/README.md), [runbooks](../runbooks/README.md) |

## Architecture decisions

The ADRs are in `implementation/00A_ARCHITECTURE_DECISIONS.md`, each with the amendments later tasks
made to it. This index is checked against that file by `TestADRIndex_InSync` (`scripts/docs`).

| ADR | Decision |
|---|---|
| ADR-001 | Go core, single Go module, monorepo |
| ADR-002 | Use the etcd Raft library (`go.etcd.io/raft/v3`), own the state machine |
| ADR-003 | Authority split: Postgres owns state; Raft owns coordination; fencing guarantees safety |
| ADR-004 | Pull-based dispatch with Postgres `SKIP LOCKED` claims |
| ADR-005 | Deterministic Raft FSM; leader-evaluated lease expiry |
| ADR-006 | KV API: CAS, small Txn, TTL leases, counters, ReadIndex reads |
| ADR-007 | At-least-once execution + idempotency + fencing; never claim exactly-once |
| ADR-008 | Acyclic definitions; conditional edges and remediation rerun instead of loops |
| ADR-009 | Transactional outbox for event publication |
| ADR-010 | Kafka via franz-go (KRaft); JSON envelopes with JSON Schema; no schema registry |
| ADR-011 | Stream correctness: persisted dedupe, recompute-from-ticks, commit-after-write |
| ADR-012 | Processor is a long-running service; workflow tasks are bounded controllers |
| ADR-013 | Two Postgres-family instances, three logical databases |
| ADR-014 | Data access: pgx v5 + sqlc; migrations: goose |
| ADR-015 | AuthN/Z: hashed API keys, RBAC roles, service tokens, audit log |
| ADR-016 | AI boundary: read-only tools over FlowForge API; FlowForge owns approvals and execution |
| ADR-017 | Frontend stack and contract generation |
| ADR-018 | Observability stack: Prometheus + Grafana + OTel Collector + Jaeger; logs in `task_logs` |
| ADR-019 | Testing approach: testcontainers, Porcupine, Toxiproxy, deterministic fakes |
| ADR-020 | State machines as pure functions + conditional SQL |
| ADR-021 | Time and clock policy |
