# FlowForge

A distributed workflow runtime and AI operations platform: a Go control plane with Postgres state and Raft-backed coordination, a Kafka and TimescaleDB market-data pipeline, a Python AI copilot with read-only tools, and a React dashboard. It is being built task by task from the blueprint below.

## Quick start

```bash
git clone https://github.com/daishakpatel/FlowForge.git && cd FlowForge
make demo               # everything in Compose, then a workflow over Kafka, a Raft failover and the AI incident loop (docs/guides/quickstart.md; Docker with 8 GB)
make stack-up STACK=core   # Compose profiles: core, ha, streaming, ai, ui, observability, full (default); stack-down, demo-failure
make images-check       # build every image; non-root, HEALTHCHECK, sizes; compose-check validates every profile
make lint test          # needs Go and golangci-lint
make dev-up             # only the databases and Kafka for host-run services: Postgres (flowforge, aiops), TimescaleDB (marketdata), Kafka (localhost:19092); dev-down, dev-reset
make topics             # create the Kafka topics of deploy/kafka/topics.yaml (idempotent)
FF_KAFKA_BROKERS=localhost:19092 go run ./cmd/flowforge-producer --clock simulated --count 10000   # publish synthetic ticks
make raft-up            # 3-node Raft KV cluster (raft-1..3, clients on 127.0.0.1:7001-7003); raft-status, raft-kill N=, raft-restart N=, raft-down
make failover-up        # the control plane on Raft: 3 schedulers (one leader), API on 127.0.0.1:8080, 2 workers; failover-down
make test-e2e-raft      # the e2e suite with FF_COORDINATION=raft (make test-e2e runs it in local mode)
make test-fault-raft    # the Raft fault-injection suite (5 runs; FF_FAULT_CONTAINERS=1 adds the Compose scenarios) → docs/testing/raft-fault-report.md
make test-fault-streaming  # the streaming fault suite (10 scenarios, 3 runs; Docker) → docs/testing/streaming-fault-report.md
scripts/demo/market-data.sh  # the market-data workflow: a successful run, then a stalled processor and the failure branch
make migrate-up         # create the flowforge schema (make migrate-status shows the version)
make test-integration   # integration tests against real databases
make test-crash         # crash-consistency tests with failpoints compiled in (docs/architecture/recovery.md)
make openapi-check      # OpenAPI spec, route parity and contract tests
make ai-lint ai-test    # the Python AI service (services/aiops; needs uv): lint and types, unit tests with no network; ai-test-integration, ai-openapi-check, ai-schema, ai-migrate
make ai-eval            # the AI evaluation gate (17 labelled incidents, mock mode; fails on a regression) → docs/testing/ai-eval-report.md
make web-lint web-test  # the dashboard (web/; needs Node 24): lint and strict types, unit tests; web-build, web-api-check, web-dev, and web-e2e after make failover-up
make test-e2e-ai        # the AI phase gate: stall → failure → AI report → approval → recovery (needs uv and Docker)
make secure-up          # the stack over TLS/mTLS (docker-compose.secure.yml; dev CA from make secure-certs); secure-smoke, secure-down; test-e2e-secure runs it in-process
make proto              # lint protos, generate internal/gen (needs the pinned buf + plugins; see docs/decisions/versions.md)

# Run the API: the first start in dev prints an admin API key once (docs/api/authentication.md)
go run ./cmd/flowforge-api &
go run ./cmd/flowforge-scheduler &   # queues tasks and finishes runs; /metrics on :8081
FF_WORKER_ID=worker-1 FF_WORKER_QUEUES=default FF_WORKER_CAPACITY=4 FF_API_GRPC_TARGET=localhost:9090 \
  FF_WORKER_TOKEN=ff_… go run ./cmd/flowforge-worker &   # runs the built-in handlers; needs a worker-role key
curl -s -X POST localhost:8080/api/v1/workflows -H "Authorization: Bearer ff_…" -H 'Content-Type: application/json' \
  --data @internal/workflow/model/testdata/market-data-hourly.json
```

The REST API (errors, pagination, idempotent run start, examples) is described in [`docs/api/README.md`](docs/api/README.md), API keys, roles, rate limits and the audit log in [`docs/api/authentication.md`](docs/api/authentication.md); the contract is [`api/openapi/flowforge.v1.yaml`](api/openapi/flowforge.v1.yaml).

Toolchain requirements, ports, profiles and troubleshooting are in [`docs/development.md`](docs/development.md); environment variables and config files in [`docs/configuration.md`](docs/configuration.md); logging, errors, IDs, clock and metrics conventions in [`docs/architecture/cross-cutting.md`](docs/architecture/cross-cutting.md); definitions, validation and state machines in [`docs/architecture/workflow-semantics.md`](docs/architecture/workflow-semantics.md); repositories, transactions and event recording in [`docs/architecture/persistence.md`](docs/architecture/persistence.md); the worker gRPC protocol in [`docs/architecture/worker-protocol.md`](docs/architecture/worker-protocol.md); the scheduler loop, leadership gate, limits and fairness in [`docs/architecture/scheduler.md`](docs/architecture/scheduler.md); the worker runtime, handler SDK and idempotency guidance in [`docs/architecture/handlers.md`](docs/architecture/handlers.md); retries, timeouts, worker-loss recovery and crash consistency in [`docs/architecture/recovery.md`](docs/architecture/recovery.md); cancel, pause, resume and the workflow timeout in [`docs/architecture/run-control.md`](docs/architecture/run-control.md); result passing, `run_if` expressions and reruns in [`docs/architecture/templating-and-rerun.md`](docs/architecture/templating-and-rerun.md); the outbox relay, the SSE event stream and retention in [`docs/architecture/events.md`](docs/architecture/events.md); publishing events to Kafka, dead letters and `flowforge-eventtail` in [`docs/architecture/event-publishing.md`](docs/architecture/event-publishing.md); the event envelope, JSON Schemas, compatibility rules, Kafka topics and client in [`docs/architecture/event-schemas.md`](docs/architecture/event-schemas.md); market-data windows, OHLCV/VWAP, indicators, lateness and the Timescale schema in [`docs/architecture/market-data-math.md`](docs/architecture/market-data-math.md); the tick generator, file loader and producer in [`docs/architecture/market-data-generator.md`](docs/architecture/market-data-generator.md); the stream processor's ingest, DLQ, dedupe and commit rules in [`docs/architecture/stream-processor.md`](docs/architecture/stream-processor.md); its bounded stages, backpressure, ack tracker, rebalances and graceful shutdown in [`docs/architecture/stream-backpressure.md`](docs/architecture/stream-backpressure.md); window aggregation, finalization, the indicator cascade and convergence in [`docs/architecture/stream-aggregation.md`](docs/architecture/stream-aggregation.md); the `market-data-hourly` workflow, its task handlers, the golden digest and the demo in [`docs/architecture/marketdata-workflow.md`](docs/architecture/marketdata-workflow.md); replay and backfill (`flowforgectl replay`) in the runbook [`docs/runbooks/market-data-replay.md`](docs/runbooks/market-data-replay.md); cron triggers in [`docs/architecture/cron.md`](docs/architecture/cron.md); the Raft log storage and coordination protos in [`docs/architecture/raft-storage.md`](docs/architecture/raft-storage.md); the Raft node, peer transport and fault-injection harness in [`docs/architecture/raft-node.md`](docs/architecture/raft-node.md); the Raft KV state machine, its commands, leases and snapshot format in [`docs/architecture/raft-fsm.md`](docs/architecture/raft-fsm.md); the KV gRPC API, its consistency and retry guarantees, the Go client and running `flowforge-raft` in [`docs/architecture/raft-kv-api.md`](docs/architecture/raft-kv-api.md); scheduler leader election, fencing epochs and worker leases in [`docs/architecture/coordination.md`](docs/architecture/coordination.md); running the 3-node Raft cluster in Compose, its status, admin subcommands and snapshot policy in [`docs/architecture/raft-operations.md`](docs/architecture/raft-operations.md), and its quorum-loss runbook in [`docs/runbooks/raft-quorum-loss.md`](docs/runbooks/raft-quorum-loss.md); multi-scheduler leadership, the two-layer epoch fence, Raft worker leases and the failure matrix in [`docs/architecture/leadership-and-fencing.md`](docs/architecture/leadership-and-fencing.md), with the runbooks [`docs/runbooks/scheduler-failover.md`](docs/runbooks/scheduler-failover.md) and [`docs/runbooks/worker-unavailable.md`](docs/runbooks/worker-unavailable.md); the AI service, its modes, provider contracts and the `aiops` schema in [`docs/architecture/ai-service.md`](docs/architecture/ai-service.md); the `AI_INVESTIGATION` task, approval requests and their executor in [`docs/architecture/ai-approvals.md`](docs/architecture/ai-approvals.md), with the runbook [`docs/runbooks/ai-approvals.md`](docs/runbooks/ai-approvals.md); the web dashboard, its state model, API-key storage and live updates in [`docs/architecture/web-ui.md`](docs/architecture/web-ui.md); using the dashboard (runs and their task graph, logs, run actions, workers and cluster, market data) in [`docs/guides/dashboard.md`](docs/guides/dashboard.md); tracing in [`docs/architecture/tracing.md`](docs/architecture/tracing.md); the metrics catalogue, Prometheus and the Grafana dashboards in [`docs/architecture/observability.md`](docs/architecture/observability.md); the alert rules, Alertmanager, their runbooks and the log audit in [`docs/architecture/alerting.md`](docs/architecture/alerting.md) (`make observability-check` runs every observability gate); TLS and mTLS, secrets from files, production guards, API-key rotation and the security scans in [`docs/security/hardening.md`](docs/security/hardening.md), and the threat model in [`docs/security/threat-model.md`](docs/security/threat-model.md); `make help` lists every target. Licensed under MIT.

## Implementation blueprint

Agent-ready build plan: 56 numbered implementation tasks in `implementation/`. To run a task with an agent, see [`prompt.md`](prompt.md).

### Start here
1. Read `implementation/00_MASTER_PROJECT_SPEC.md`, then `00A_ARCHITECTURE_DECISIONS.md`, `00E_CONTRACTS_REFERENCE.md`, `00C_AGENT_OPERATING_RULES.md`.
2. Use `implementation/00B_IMPLEMENTATION_INDEX.md` to navigate (dependency graph, critical path, progress checklist).
3. Hand an AI coding agent `implementation/phase-01-foundation/01.01_*.md` and follow each task's Handoff Instructions.

### Contents
| File | Purpose |
|---|---|
| `original/` | the source specification v1.0 |
| `implementation/00_MASTER_PROJECT_SPEC.md` | audited, updated master spec (tags: existing / recommended addition / optional) |
| `implementation/00A_ARCHITECTURE_DECISIONS.md` | ADRs |
| `implementation/00B_IMPLEMENTATION_INDEX.md` | roadmap, dependency graph, parallel groups, checklists |
| `implementation/00C_AGENT_OPERATING_RULES.md` | rules for implementation agents |
| `implementation/00D_AUDIT_REPORT.md` | audit findings and resolutions |
| `implementation/00E_CONTRACTS_REFERENCE.md` | DDL, state machines, APIs, topics, env vars |
| `implementation/00F_COMPLETION_REPORT_TEMPLATE.md` | per-task completion report |
| `implementation/00G_QUALITY_CONTROL_REPORT.md` | blueprint QC results |
| `implementation/phase-*/` | numbered task files |
