# Known limitations

What FlowForge does not do, or does only within limits. Each item says where it is decided or
measured. Component-level details are in the *Limitations* section of each page under
[`architecture/`](architecture/). Nothing here is planned for v1 unless the roadmap says so.

## Guarantees

- **At-least-once execution, never exactly-once** (ADR-007). A task can run more than once: after a
  worker loss, a lease expiry or a retry. Fencing makes sure only one attempt's result is accepted,
  but side effects outside FlowForge are the handler's to make idempotent
  ([`handlers.md`](architecture/handlers.md)).
- **Events are at least once and ordered per run only.** The outbox relay publishes each event at
  least once (ADR-009); consumers dedupe on the event id. A dead-lettered event is missing from its
  topic ([`event-publishing.md`](architecture/event-publishing.md#limitations)).
- **Acyclic workflows only** (ADR-008): loops are expressed as conditional branches and remediation
  reruns.
- **The single-leader guarantee assumes bounded clock-rate drift** between the schedulers and the
  Raft leader; the Postgres epoch fence makes a violation harmless, never invisible
  ([`coordination.md`](architecture/coordination.md#limitations)).

## Deployment

- **Single region, single Postgres.** There is no Postgres replication or failover: the database
  is a single point of failure for state, and its outage stops progress (runs resume afterwards;
  [`database.md`](runbooks/database.md)). Backups are logical dumps
  ([`operations.md`](operations.md#backup-and-restore)), so recovery loses what was written since
  the last backup.
- **Static Raft membership.** Three voters, fixed at start; a node can be replaced under the same
  id, not added or removed ([`raft-operations.md`](architecture/raft-operations.md#limitations)).
- **Compose is the supported deployment.** The Kubernetes manifests (task 09.06,
  [guide](guides/kubernetes.md#limitations)) are checked on a single-node kind cluster only; the
  `prod-example` overlay is validated but has never been deployed, and no multi-host deployment is tested.
- **The development Kafka has one broker** (replication factor 1). TLS and SASL to Kafka are
  configuration only: no test runs against a secured broker
  ([`hardening.md`](security/hardening.md#enabling-tls)).
- **Certificates are read at startup** and nothing alerts on their expiry
  ([`cert-key-rotation.md`](runbooks/cert-key-rotation.md)).
- **The AI service runs as one process**: two replicas would both resume the same unfinished
  investigations ([`ai-investigation-graph.md`](architecture/ai-investigation-graph.md#limitations)).

## Data and events

- **JSON events with JSON Schema, no schema registry** (ADR-010). The broker does not validate
  payloads; producers and consumers do, and compatibility is checked in CI
  ([`event-schemas.md`](architecture/event-schemas.md#limitations)).
- **Market-data history is bounded:** ticks older than 14 days are rejected (`too_old`), and late
  ticks beyond `FF_STREAM_MAX_LATENESS` go to the dead-letter topic; rebuilding older windows needs
  a replay ([`market-data-replay.md`](runbooks/market-data-replay.md#limitations)).
- **Event and log retention leaves silent gaps:** an SSE client resuming past the retention window
  continues after the deleted events ([`events.md`](architecture/events.md#limitations)).

## AI copilot

- **Advisory and read-only** (ADR-016). It proposes; FlowForge executes only what an operator
  approves.
- **The evaluation gate runs in mock mode** (`make ai-eval`, 17 labelled incidents): it proves the
  pipeline, the tools, the guardrails and the report format, not the quality of a real model's
  answers. Mock mode builds its analysis from the evidence itself
  ([`ai-evaluation.md`](testing/ai-evaluation.md)).
- **Secret scrubbing matches known shapes;** an unusual secret in free text can reach the model
  ([`ai-guardrails.md`](architecture/ai-guardrails.md#limitations)).

## Performance

- **Measured on one laptop, not a cluster.** Every number in the
  [performance report](testing/performance-report.md) comes from Docker on one Apple-silicon
  machine, with the environment recorded per run; nothing is extrapolated to other hardware. The
  report lists the §6.1 targets that were missed, why, and what would fix them; the largest is Raft
  write latency, bounded by one disk sync per write.
- **No CI performance gates:** shared runners are too noisy, so CI only proves the scenarios run
  ([`benchmark-methodology.md`](testing/benchmark-methodology.md)).

## Security

- **API keys, not users.** There is no SSO or user directory; roles are attached to keys
  ([`authentication.md`](api/authentication.md)). The dashboard keeps its key in the browser
  ([`web-ui.md`](architecture/web-ui.md)).
- **Metrics and health endpoints are unauthenticated** plain HTTP on the internal ports; keep them
  on a private network ([`hardening.md`](security/hardening.md#enabling-tls)).
- **The published dev keys and passwords** in `docker-compose.yml` are refused when `FF_ENV=prod`,
  but anything run with `FF_ENV=dev` accepts them.
