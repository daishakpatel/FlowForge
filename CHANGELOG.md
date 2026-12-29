# Changelog

All notable changes to FlowForge. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [Semantic Versioning](https://semver.org/). The public surface that semver covers:
the REST API (`api/openapi/flowforge.v1.yaml`), the event schemas (`schemas/events/`), the
configuration variables ([`docs/configuration.md`](docs/configuration.md)), the CLI and the database
migrations (forward-only, never destructive: NFR-DEV-03).

## [1.0.0] — not yet tagged

The first release: everything the [master spec](implementation/00_MASTER_PROJECT_SPEC.md) requires,
built in 56 tasks over 10 phases. The tag is cut by following
[`docs/release-checklist.md`](docs/release-checklist.md). What was built, how each requirement is
proved, and what was not done: [`docs/final-completion-report.md`](docs/final-completion-report.md).

### Added

- **Workflow engine** (phases 2–3): versioned DAG definitions with validation; runs with retries,
  backoff, timeouts, `run_if` branches and result passing; cancel, pause, resume and remediation
  reruns; cron triggers; idempotent run start. Pull-based dispatch with per-run and per-queue
  limits, worker leases, lost-worker recovery and graceful drain. Every attempt is fenced, so a
  stale attempt cannot commit (FR-WF-*).
- **Raft coordination** (phase 4): a 3-node Raft KV (etcd raft) with CAS, leases, counters and
  linearizable reads; scheduler leader election with epoch fencing in Postgres; checked for
  linearizability with Porcupine under faults (FR-RAFT-*).
- **Streaming pipeline** (phase 5): a transactional outbox to Kafka; JSON Schema event envelopes
  with compatibility checks; a tick generator and file loader; a validating, deduplicating
  processor with bounded backpressure; OHLCV, VWAP and indicators in TimescaleDB; replay and
  backfill; the market-data workflows (FR-KAFKA-*).
- **AI operations copilot** (phase 6): a knowledge base over the runbooks and docs; a LangGraph
  investigation with typed read-only tools; evidence-grounded reports that separate facts from
  hypotheses; proposals that only FlowForge executes, after an operator approves; a prompt-injection
  suite and an evaluation gate (FR-AI-*, FR-KB-*).
- **Dashboard** (phase 7): runs, DAG view, workers and cluster, streaming, AI investigations and
  approvals (FR-UI-*).
- **Observability** (phase 8): OpenTelemetry traces across every service, a metrics catalogue that
  CI checks, Grafana dashboards, Prometheus alert rules with runbooks, JSON logs with trace ids
  (NFR-OBS-*).
- **Hardening and deployment** (phase 9): API keys with roles, rate limits and an audit log;
  TLS and mTLS between the services; a secure Compose profile; load tests and a performance report;
  a chaos suite over the degraded-behavior matrix; backup and restore scripts with a nightly check;
  the documentation set; Kubernetes manifests (Kustomize) checked on kind (FR-SEC-*, NFR-*).
- **Release validation** (10.01): [`docs/traceability.md`](docs/traceability.md) maps all 95
  requirements to implementation and test evidence, and `make traceability-check` fails on a
  requirement without it; `make verify-all` runs every gate and records each one's duration;
  migration upgrade tests from every phase's schema with data (`test/migrations/`).

### Fixed

- `scripts/ops/backup.sh` wrote a partial backup when some Raft nodes were down; it now copies all
  three or none and marks a complete backup with `taken-at`. `restore.sh` refuses an incomplete
  backup, reads every dump before dropping a database, and fails on a marketdata statement it could
  not restore instead of reporting success (10.01, found in the 09.06 review).

### Known limitations

At-least-once execution, never exactly-once; a single Postgres; static Raft membership; no schema
registry; an AI evaluation gate that runs a mock model; performance measured on one laptop, with
four §6.1 targets missed. All of them, with their evidence: [`docs/limitations.md`](docs/limitations.md)
and the [performance report](docs/testing/performance-report.md).

[1.0.0]: https://github.com/daishakpatel/FlowForge/releases/tag/v1.0.0
