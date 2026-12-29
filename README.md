# FlowForge

A distributed workflow runtime with an AI operations copilot. A Go control plane runs workflows
(DAGs of tasks) on a pool of workers, keeps its state in Postgres and its coordination in a 3-node
Raft cluster; a Kafka and TimescaleDB pipeline turns market ticks into OHLCV windows; a Python AI
service investigates failed runs with read-only tools and proposes recovery actions that an
operator approves; a React dashboard shows all of it.

## Why

Workflow engines are easy to demo and hard to trust: a worker dies mid-task, two schedulers both
think they lead, the event bus goes down, a retry runs a side effect twice. FlowForge is built to
show those failures handled on purpose: state in one transactional store, coordination in Raft,
every leader and attempt fenced, events through an outbox, at-least-once execution stated plainly,
and every failure it claims to survive exercised by a test and reported with what was observed.
The AI copilot is held to the same standard: it reads, cites evidence and proposes; it never acts
on its own.

## Features

| Area | Shipped | Optional, not built ([spec §15](implementation/00_MASTER_PROJECT_SPEC.md)) |
|---|---|---|
| Workflows | DAG definitions with validation and versions; retries with backoff; timeouts; `run_if` branches; result passing; cancel, pause, resume; remediation reruns; cron triggers; idempotent run start | Priority queues; workflow version migration |
| Execution | Pull-based dispatch (`SKIP LOCKED`); per-run and per-queue limits; worker leases; recovery of lost workers; graceful shutdown (drain or abandon) | Worker autoscaling |
| Coordination | 3-node Raft KV (etcd raft): CAS, leases, counters, linearizable reads; scheduler leader election with epoch fencing in Postgres | Dynamic Raft membership |
| Events | Transactional outbox to Kafka; SSE stream; JSON Schema envelopes with compatibility checks | Schema registry |
| Market data | Tick generator and file loader; validating, deduplicating processor with backpressure; OHLCV, VWAP and indicators in TimescaleDB; replay and backfill | Flink variant, live market feeds |
| AI copilot | Knowledge base over the runbooks and docs; LangGraph investigation with typed read-only tools; evidence-grounded reports; operator approvals executed by FlowForge; an evaluation gate | Real-model evaluation in CI |
| Operations | REST API with API keys, roles, rate limits and an audit log; dashboard; Prometheus, Grafana, Jaeger, Alertmanager with alert rules and runbooks; TLS/mTLS; backup and restore; Kubernetes manifests (Kustomize, checked on kind) | multi-tenancy and quotas; audit hash chain |

## Architecture

```mermaid
flowchart LR
  ui[Dashboard] --> api[flowforge-api]
  cli[flowforgectl] --> api
  api --> pg[(Postgres<br/>state + outbox)]
  sched[schedulers ×3<br/>one leader] --> pg
  sched -- leader election, epochs --> raft[(Raft KV ×3)]
  api -- worker leases --> raft
  workers[workers] -- claim, report --> api
  sched -- outbox relay --> kafka[(Kafka)]
  producer[producer] --> kafka --> processor[processor] --> ts[(TimescaleDB)]
  workers -- AI_INVESTIGATION --> ai[ai-ops]
  ai -- read-only --> api
```

**Postgres owns state, Raft owns coordination, fencing keeps them consistent** (ADR-003): a new
scheduler leader raises an epoch in Postgres before acting, so a deposed leader's late write is
rejected, and every attempt carries a fencing token, so a lost worker's late report is too. The
full picture, data flows and failure semantics: [`docs/architecture/overview.md`](docs/architecture/overview.md).

## Components

| Component | Responsibility |
|---|---|
| `flowforge-api` | REST API, SSE events, the worker gRPC API, approvals |
| `flowforge-scheduler` | Promotes and queues tasks, finishes runs, retries, timeouts, recovery, cron, the outbox relay; one leader among several |
| `flowforge-worker` | Claims tasks for its queues and runs the handlers |
| `flowforge-raft` | The Raft KV: leader key, epochs, worker leases |
| `flowforge-producer`, `flowforge-processor` | Market ticks into Kafka; validated ticks and windows into TimescaleDB |
| `ai-ops` | Investigations, reports and proposals (Python, FastAPI, LangGraph, pgvector) |
| `web` | The dashboard (React) |
| `flowforgectl` | CLI: workflows, runs, API keys, topics, replay |

## Technology

Go 1.27 (pgx and sqlc, goose, gRPC, etcd raft, franz-go, OpenTelemetry), Postgres 16 with pgvector,
TimescaleDB, Kafka (KRaft), Python 3.12 (FastAPI, LangGraph), React and TypeScript, Prometheus,
Grafana, Jaeger, Docker Compose. Every version is pinned in
[`docs/decisions/versions.md`](docs/decisions/versions.md).

## Quick start

```bash
git clone https://github.com/daishakpatel/FlowForge.git && cd FlowForge
make demo      # needs Docker with 8 GB: builds and starts everything, then runs the demo below
```

Then open the dashboard at <http://127.0.0.1:8088>, Grafana at <http://127.0.0.1:3000> and Jaeger at
<http://127.0.0.1:16686>. Smaller stacks (`make stack-up STACK=core`; profiles `core`, `ha`,
`streaming`, `ai`, `ui`, `observability`, `full`), the images and troubleshooting:
[`docs/guides/quickstart.md`](docs/guides/quickstart.md). Running services on the host for
development: [`docs/development.md`](docs/development.md).

## Demo

`make demo` runs, unattended, on the full stack:

1. registers the demo workflows and runs `market-data-hourly`: 6,000 ticks through Kafka into
   TimescaleDB, windows aggregated and checked;
2. stops the leading scheduler and shows another take over while work continues;
3. stalls the processor so a run fails, has the AI copilot investigate it, and leaves the report
   and its proposals in the dashboard for you to approve (`make demo-failure` repeats only this).

The nightly workflow runs it on a fresh clone. Step by step: [`docs/guides/quickstart.md`](docs/guides/quickstart.md);
the dashboard: [`docs/guides/dashboard.md`](docs/guides/dashboard.md).

## Failure scenarios

Each of these is injected by a test and its outcome reported, expected against observed, in
[`docs/testing/fault-report.md`](docs/testing/fault-report.md):

- a worker killed mid-task: its lease expires and the task runs elsewhere; one result is accepted;
- the scheduler leader killed or frozen: another takes over; the old one's writes are fenced;
- a Raft node lost, the Raft leader killed, the quorum lost and regained;
- Postgres cut off or slowed; Kafka down while workflows run; the processor crashed mid-batch;
- the AI service down or failing; SIGTERM to every service; a random-fault soak.

What to do when they happen in operation: [`docs/runbooks/`](docs/runbooks/README.md).

## Testing

```bash
make lint test          # golangci-lint with the boundary rules; unit tests with -race
make test-integration   # real Postgres, TimescaleDB and Kafka (Docker)
make test-e2e           # the binaries end to end; test-e2e-raft, test-e2e-ai, test-e2e-secure
make test-fault-raft    # Raft faults and linearizability; test-fault-streaming for the pipeline
make test-chaos         # the degraded-behavior matrix, combined faults, soak, SIGTERM
make ai-lint ai-test ai-eval   # the AI service and its evaluation gate (needs uv)
make web-lint web-test  # the dashboard (needs Node 24)
make docs-qa            # generated references, runbooks, links, Mermaid, API reference
make k8s-validate       # the Kustomize overlays against the Kubernetes schemas; k8s-dry-run, k8s-smoke on kind
make traceability-check # every spec requirement has implementation and test evidence (docs/traceability.md)
make verify-all         # every gate above and more, in order; results and durations in tmp/verify-all/summary.md
```

The pyramid, every suite, the CI map and the reports: [`docs/testing/README.md`](docs/testing/README.md).
`make help` lists every target.

## Observability

Prometheus metrics from every service (catalogue: [`metrics/catalogue.yaml`](metrics/catalogue.yaml)),
nine Grafana dashboards, OpenTelemetry traces across the API, scheduler, workers, Kafka and the AI
service, 20 alert rules each linked to a runbook, and JSON logs with trace ids
([`observability.md`](docs/architecture/observability.md), [`alerting.md`](docs/architecture/alerting.md)).
Screenshots from the running demo:

| Run and its task graph | Cluster: Raft and workers | AI report with evidence |
|---|---|---|
| ![A run's task graph](docs/guides/img/run-detail.png) | ![Cluster status](docs/guides/img/cluster.png) | ![An AI report](docs/guides/img/ai-report.png) |

## Performance

Twelve load scenarios measure FlowForge against the master spec's §6.1 targets on one documented
machine, with warm-up, repetitions and the environment recorded, under a written
[methodology](docs/testing/benchmark-methodology.md). The [performance report](docs/testing/performance-report.md)
gives every result, puts the targets that were missed first with their cause, and claims nothing
it did not measure.

## Architecture decisions

21 ADRs, each with the amendments later tasks made: indexed in
[`docs/architecture/overview.md`](docs/architecture/overview.md#architecture-decisions), in full in
[`implementation/00A_ARCHITECTURE_DECISIONS.md`](implementation/00A_ARCHITECTURE_DECISIONS.md).

## Limitations

At-least-once execution, never exactly-once; a single region with a single Postgres; static Raft
membership; JSON events without a schema registry; an AI evaluation gate that runs a mock model;
performance measured on one laptop. The full list: [`docs/limitations.md`](docs/limitations.md).

## Roadmap

All 56 tasks are built (the checklist is
[`implementation/00B_IMPLEMENTATION_INDEX.md`](implementation/00B_IMPLEMENTATION_INDEX.md)); what
v1.0.0 contains and how each requirement is proved: the
[final completion report](docs/final-completion-report.md) and the [changelog](CHANGELOG.md). The
optional enhancements of [spec §15](implementation/00_MASTER_PROJECT_SPEC.md) that were not built
are listed there; none blocks the release.

## Documentation

| For | Start with |
|---|---|
| Understanding the system | [Architecture overview](docs/architecture/overview.md) |
| Running it | [Quickstart](docs/guides/quickstart.md), [development](docs/development.md), [dashboard guide](docs/guides/dashboard.md), [Kubernetes](docs/guides/kubernetes.md) |
| Operating it | [Operations](docs/operations.md) (configuration, upgrades, backup and restore), [runbooks](docs/runbooks/README.md), [security hardening](docs/security/hardening.md), [threat model](docs/security/threat-model.md) |
| Using the API | [REST API](docs/api/README.md), [authentication](docs/api/authentication.md), [CLI](docs/api/cli.md), [gRPC reference](docs/api/grpc.md), [internal read API](docs/api/internal-read-api.md), [market data](docs/api/marketdata.md) |
| Configuring it | [Configuration](docs/configuration.md), [`.env.example`](.env.example) |
| Testing it | [Testing](docs/testing/README.md), [requirements traceability](docs/traceability.md) |
| Its limits | [Limitations](docs/limitations.md) |
| Releasing it | [Release checklist](docs/release-checklist.md), [final completion report](docs/final-completion-report.md), [changelog](CHANGELOG.md) |

## Repository map

| Path | Contents |
|---|---|
| `cmd/` | The binaries: `flowforge-api`, `-scheduler`, `-worker`, `-raft`, `-producer`, `-processor`, `-migrate`, `-eventtail`, `-healthcheck`, and `flowforgectl` |
| `internal/` | The Go packages: API, scheduler, worker runtime, Raft KV, coordination, persistence, outbox, stream processing, observability |
| `pkg/` | Importable packages: the event envelope and schemas (`events`) and the API client (`client`) |
| `api/openapi/`, `proto/`, `schemas/` | The contracts: OpenAPI specs, protobufs, JSON Schemas |
| `migrations/` | goose migrations per database |
| `services/aiops/` | The AI service (Python) |
| `web/` | The dashboard (React) |
| `workflows/` | The demo workflow definitions |
| `deploy/` | Dockerfiles, Prometheus, Grafana, Alertmanager and Kafka configuration |
| `kb/` | The AI knowledge-base sources |
| `metrics/` | The metrics catalogue |
| `scripts/` | Demo, CI, bench, chaos, docs and operations scripts |
| `test/` | E2E, fault, chaos and load suites |
| `docs/` | Everything linked above |
| `implementation/`, `original/` | The build plan (56 tasks, ADRs, contracts) and the source specification |

## Implementation blueprint

FlowForge was built task by task from an agent-ready plan in `implementation/`: read
`00_MASTER_PROJECT_SPEC.md`, then `00A_ARCHITECTURE_DECISIONS.md`, `00E_CONTRACTS_REFERENCE.md` and
`00C_AGENT_OPERATING_RULES.md`; `00B_IMPLEMENTATION_INDEX.md` has the dependency graph and the
checklist; each task's completion report is in [`docs/implementation-reports/`](docs/implementation-reports/).
To run a task with an agent, see [`prompt.md`](prompt.md).

Licensed under MIT.
