# Testing

How FlowForge is tested, how to run each suite, where CI runs it, and where the reports are. The
approach is ADR-019: real dependencies in containers rather than mocks, deterministic fakes for
time and randomness, and fault injection for every failure the system claims to survive.

## The pyramid

| Layer | What it proves | Where | Run with | Needs |
|---|---|---|---|---|
| Unit | Pure logic: state machines, DAG validation, expressions, retry math, the Raft FSM, market-data math, handlers against fakes; `-race` everywhere | `*_test.go` beside the code | `make test` | Go |
| Integration | Repositories, migrations, claims, the outbox, the API against real Postgres, TimescaleDB and Kafka (testcontainers) | `//go:build integration` | `make test-integration` | Docker |
| Crash consistency | A process killed at each failpoint leaves consistent state ([`recovery.md`](../architecture/recovery.md)) | tags `integration failpoint` | `make test-crash` | Docker |
| Contract | The REST API matches `api/openapi/*.yaml` (routes, schemas, examples); the AI service's spec; the dashboard's generated client; protos and sqlc output are what the sources generate | `api/openapi`, `web/`, `services/aiops` | `make openapi-check`, `make ai-openapi-check`, `make web-api-check`, `make proto-check`, `make sqlc-check` | Go, uv, Node |
| End to end | The real binaries in-process against containers: workflows, failover, worker loss, cancel, cron, events, market data, the AI loop, TLS | `test/e2e` (tag `e2e`) | `make test-e2e`, `make test-e2e-raft`, `make test-e2e-ai`, `make test-e2e-secure` | Docker (+ uv for AI) |
| Raft correctness | Linearizability of the KV under partitions and crashes (Porcupine) and the fault scenarios | `test/fault/raft` (tag `fault`) | `make test-fault-raft` | Docker |
| Streaming faults | Broker restarts, processor crashes, slow and failing databases, duplicates, late data: no loss, no double counting | `test/fault/streaming` | `make test-fault-streaming` | Docker |
| System chaos | The degraded-behavior matrix, combined faults, a random-fault soak and SIGTERM on every service, with invariants I1–I7 checked after each | `test/e2e/chaos_*`, `test/chaos` (tags `e2e,chaos`) | `make test-chaos`, `make chaos-smoke`, `make chaos-soak` | Docker |
| AI evaluation | 17 labelled incidents through the investigation graph in mock mode; fails on a regression past its thresholds | `services/aiops` | `make ai-eval` | uv |
| Observability | Metrics catalogue, dashboards, alert rules (promtool unit tests both ways), the log audit | `internal/obs`, `deploy/prometheus/tests` | `make observability-check` | Docker, uv |
| Load | Twelve scenarios against the §6.1 targets, under the [methodology](benchmark-methodology.md) | `test/e2e/load_*`, `test/load` (tags `e2e,load`) | `make bench` (hours), `make bench-smoke` | Docker |
| Dashboard | Unit tests, and Playwright against the running stack | `web/` | `make web-test`, `make web-e2e` | Node, the stack |
| Docs | Generated references up to date, runbook completeness, links, Mermaid, backup and restore | `scripts/docs`, `scripts/ops` | `make docs-qa`, `make backup-restore-check` | Docker |
| Demo | A fresh clone runs `make demo` end to end | `scripts/demo`, `scripts/ci/fresh-clone-check.sh` | `make demo` | Docker (8 GB) |

`make lint` runs golangci-lint over every build tag, with the boundary rules of `00C`
(`make lint-selftest` proves the rules fire). `make cover-check` fails when a gated package tree is
below 70% coverage.

## How to run a suite

```bash
make test                       # unit, with -race
make test-integration           # needs Docker
go test -count=1 -tags integration -run TestScheduler_RoundRobinServesEveryRun ./internal/scheduler/   # one test
go test -count=1 -tags e2e -run TestKafkaOutageDoesNotAffectWorkflows -v ./test/e2e/ # one e2e test
make test-e2e                   # every e2e test, local coordination; test-e2e-raft for Raft mode
make test-chaos CHAOS_RUNS=1    # the chaos suite once (CI runs it three times nightly)
make bench-one SCENARIO=L6a     # one load scenario with the full methodology
```

E2E tests build the binaries once per package run (with `-race`, except for the load scenarios)
and start their own containers; `FF_E2E_LOG_DIR` keeps every process's log. How the harness works:
[`e2e.md`](e2e.md); fault injection: [`fault-injection.md`](fault-injection.md); chaos:
[`chaos-method.md`](chaos-method.md); AI evaluation: [`ai-evaluation.md`](ai-evaluation.md).

## CI map

| Workflow | When | Jobs |
|---|---|---|
| `go.yml` | Every push and pull request | `lint` (lint, lint-selftest), `test` (unit with race and coverage floors), `integration` (integration, crash, openapi-check), `fault-raft` and `fault-streaming` (one run each), `aiops` (lint, tests, OpenAPI, eval gate, integration), `web` (lint, tests, API check, build), `e2e`, `metrics-audit` (alerts, metrics, log audit), `bench-smoke`, `proto` (drift and breaking changes), `sqlc-drift`, `build` |
| `docs.yml` | Every push and pull request | `docs-check` (generated references, runbook lint, ADR index), links, Mermaid, the Redoc build of the API references (uploaded as an artifact) |
| `k8s.yml` | Every push and pull request | `make k8s-validate` (kustomize build and kubeconform, strict) and `make k8s-dry-run` (server dry-run of every overlay on kind); `make k8s-smoke` is run by hand |
| `images.yml` | Every push and pull request; weekly | hadolint, Compose config, every image built and scanned, profiles `core` and `ui` booted |
| `security.yml` | Every push and pull request; weekly | govulncheck, pip-audit, npm audit, gitleaks, trivy and the SBOM, the scanner self-test |
| `nightly.yml` | Every night | Raft faults ×5, streaming faults ×3, chaos ×3, a 30-minute soak, the AI full loop, `make demo` followed by `make backup-restore-check`, the fresh-clone check |
| `chaos.yml` | Pull requests labelled `chaos` | A 5-minute soak |

## Reports

| Report | Produced by |
|---|---|
| [`performance-report.md`](performance-report.md) (raw results in `results/`) | `make bench` |
| [`fault-report.md`](fault-report.md): every fault, expected against observed | `make test-chaos` (with the Raft and streaming suites' results) |
| [`chaos-report.md`](chaos-report.md) | `make test-chaos` |
| [`raft-fault-report.md`](raft-fault-report.md) | `make test-fault-raft` |
| [`streaming-fault-report.md`](streaming-fault-report.md) | `make test-fault-streaming` |
| [`ai-eval-report.md`](ai-eval-report.md) | `make ai-eval` |
| [`phase3-gate.md`](phase3-gate.md) | The phase 3 engine gate |
| Task completion reports | [`implementation-reports/`](../implementation-reports/) |
