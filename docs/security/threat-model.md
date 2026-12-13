# Threat model

A security review checklist for FlowForge (task 09.01): its trust boundaries, the STRIDE threats per component, what mitigates each, and the risks that remain. How to switch the controls on is in [hardening](hardening.md).

## Assets

- **Control of work:** starting, cancelling, rerunning and approving runs (operator and admin keys).
- **Credentials:** API keys (stored as hashes), worker tokens, `FF_RAFT_ADMIN_TOKEN`, database and Kafka credentials, the LLM provider key, TLS private keys.
- **Coordination state:** the Raft log and KV (scheduler leadership, fencing epochs, worker leases).
- **Run data:** inputs, results, task logs, market data. Results and logs may hold whatever handlers put in them.
- **Audit trail:** `audit_log`, which must record who changed what.

## Trust boundaries

| Boundary | Who is on the far side | Authentication | Transport (secure profile / `FF_ENV=prod`) |
|---|---|---|---|
| Client ↔ REST API | operators, the dashboard, `flowforgectl`, automation | API key (role: viewer, operator, admin) | server TLS |
| Worker ↔ API worker gRPC | worker processes | worker API key, plus a client certificate | mTLS |
| API, scheduler ↔ Raft KV; Raft peer ↔ peer | FlowForge's own processes | a certificate from `FF_TLS_CA` (the `Admin` service also needs `FF_RAFT_ADMIN_TOKEN`) | mTLS |
| Worker ↔ AI service | workers running `AI_INVESTIGATION` | `FF_AI_SERVICE_KEY` bearer, plus a client certificate | mTLS |
| AI service ↔ internal read API | the AI service | `ai-readonly` API key | server TLS |
| AI service ↔ LLM provider | a third party | the provider key | HTTPS |
| Services ↔ Postgres, Kafka | infrastructure | database and broker credentials | `sslmode`; Kafka SSL/SASL (configuration only) |
| CI ↔ dependencies | package registries, base images | pinned versions and action SHAs | HTTPS |

**Fencing is the safety backbone (ADR-003).** Every write a scheduler or worker makes carries the fencing epoch or lease it holds, and Postgres refuses writes from a stale epoch. So a deposed leader, a paused worker or a replayed message cannot corrupt state, even if its credential is still valid. Fencing does not stop a *current* credential acting within its role: a stolen operator key can cancel runs, and a stolen worker key can complete the tasks it holds leases for.

## STRIDE per component

### REST API (`flowforge-api`, `/api/v1`)

| Threat | Mitigation | Residual risk |
|---|---|---|
| **S** forged identity | API keys: a 12-character id plus a 256-bit secret, stored as a salted hash and compared in constant time; expiry; revocation within 30 s across instances | a leaked key works until revoked or expired |
| **S** guessing keys | lockout after 10 wrong secrets per address and key id in 15 min (429 for further wrong secrets; the right one always passes, so a known key id cannot be locked out by others), each attempt audited | per instance and in memory: 10 × N guesses per window with N instances (still hopeless against 256 bits) |
| **T** tampering in transit | server TLS; production refuses plaintext listeners unless `FF_ALLOW_PLAINTEXT=true` | `FF_ALLOW_PLAINTEXT` trusts the network to encrypt |
| **R** denying an action | every mutation and every refusal is an `audit_log` row (key id, role, action, resource, outcome), with no secrets or bodies | an allowed `GET` is not audited; a failed audit write does not fail the request (it is logged and counted in `flowforge_audit_write_failures_total`) |
| **I** data leaks | role checks on every route (`00E` §9, enforced by a test over all routes); error envelopes without internals; secrets print as `***` | any viewer can read every run's inputs, results and logs: there is no per-tenant isolation |
| **D** overload | per-key rate limits (`FF_API_RATE_LIMIT_RPS`), the SSE connection cap, request body limits | per instance |
| **E** privilege escalation | four fixed roles; only admins manage keys; production refuses a published dev key as the bootstrap admin key | an admin key can mint keys of any role |

### Worker gRPC (`:9090`) and workers

| Threat | Mitigation | Residual risk |
|---|---|---|
| **S** a rogue worker | worker API key plus a client certificate from `FF_TLS_CA` | a holder of both can register and claim tasks |
| **T** a stale or duplicate completion | attempt fencing tokens and leases: a completion from a lost lease is refused | a worker holding a valid lease can report any result for that attempt |
| **E** a handler escaping its task | handlers run inside the worker process | no sandbox: a handler runs with the worker's privileges, so deploy only reviewed handlers |

### Scheduler

| Threat | Mitigation | Residual risk |
|---|---|---|
| **S/T** two leaders | Raft leader election with fencing epochs checked in Postgres | none known; see [leadership and fencing](../architecture/leadership-and-fencing.md) |
| **D** a stuck leader | lease TTL (`FF_LEADER_TTL`) and failover; the `SchedulerNoLeader` alert | dispatch pauses for up to the TTL |

### Raft cluster (`flowforge-raft`)

| Threat | Mitigation | Residual risk |
|---|---|---|
| **S** a fake peer or client | mTLS on the peer transport and the KV API (`FF_TLS_CLIENT_AUTH=require`) | **the CA is the trust boundary**: any certificate it signed is accepted as a peer and as a KV client, with no per-identity authorization. Issue certificates from this CA only to FlowForge processes |
| **T** state tampering | TLS in transit; `Cluster.Status` reports each node's `state_hash`, so a diverging node shows | anyone with disk access to a node can stop or wipe it (a quorum survives one loss) |
| **E** admin operations | the `Admin` service (leader transfer, snapshot, compaction) needs `FF_RAFT_ADMIN_TOKEN` and is disabled when it is empty | one token shared by all operators |

### Postgres and TimescaleDB

| Threat | Mitigation | Residual risk |
|---|---|---|
| **I/T** credentials and traffic | DSNs are secrets (redacted, `_FILE`); production refuses the dev DSNs and DSNs without TLS | `sslmode=require` encrypts but does not verify the server: use `verify-full` with a known CA |
| **T** SQL injection | every query goes through sqlc or bind parameters; no SQL built from strings | — |

### Kafka and the stream processor

| Threat | Mitigation | Residual risk |
|---|---|---|
| **S/T** forged or altered events | events are produced only from the transactional outbox; consumers validate the envelope and JSON Schema and send bad records to the DLQ | without SASL, anyone on the broker network can produce to the topics. SSL/SASL is configuration only: no prod rule requires it and the secure profile does not use it |
| **D** a flood of bad records | the DLQ, bounded stages, lag and DLQ alerts | the processor falls behind until the flood stops |

### AI plane (AI service, internal read API, approvals)

| Threat | Mitigation | Residual risk |
|---|---|---|
| **S** calling the AI service | `FF_AI_SERVICE_KEY` bearer, plus mTLS in the secure profile | — |
| **T** prompt injection through task logs, results or knowledge-base text | evidence is wrapped and marked untrusted; the tool client can only `GET` allow-listed `/internal/v1` paths; arguments are typed and bounded; every model output is validated against the report schema ([guardrails](../architecture/ai-guardrails.md)) | a poisoned log can still mislead the report's *content*; reports are advisory |
| **E** the AI acting on the system | the AI only *proposes*. A proposal becomes an approval request only if its `action_type` is allow-listed, runs only after an operator approves it, and the executor re-checks the run's current state first ([approvals](../architecture/ai-approvals.md)) | an operator who approves without reading is the remaining control |
| **I** secrets reaching the model or the report | the `ai-readonly` role reads only `/internal/v1`, which redacts secret patterns (plus `FF_AI_READ_REDACT_PATTERNS`) before anything leaves FlowForge; the tool layer redacts again | redaction is pattern-based, so a secret in an unusual format can pass. In live mode the redacted evidence goes to the LLM provider |
| **D** runaway investigations | per-investigation tool-call and evidence-byte budgets, a per-call provider timeout, a per-key read rate limit | live-mode provider cost is bounded per investigation, not per day |

### Dashboard (`web/`)

| Threat | Mitigation | Residual risk |
|---|---|---|
| **I** stealing the API key | held in memory and `sessionStorage` (this tab only), never `localStorage` or a cookie; sent only as a bearer header | script running in the page could read it |
| **T** XSS | React escaping, no raw HTML, `Content-Security-Policy: default-src 'self'` | — |

### Supply chain and CI

| Threat | Mitigation | Residual risk |
|---|---|---|
| **T** a vulnerable or malicious dependency | `security.yml`: govulncheck, pip-audit, npm audit, trivy, gitleaks over the full history, an SBOM, and a self-test proving the scanners still fail on a seeded vulnerability; exceptions expire within 90 days | scanners match *known* advisories only, so a newly malicious package passes. Base images are scanned in 09.02 |
| **I** a committed secret | gitleaks over the full history on every push | a secret is exposed from the moment it is pushed: rotate it first |
| **T** tampered actions | actions pinned to commit SHAs; a read-only `contents` token | — |

## Accepted risks (09.01)

| Risk | Why accepted | Revisit |
|---|---|---|
| orjson 3.13.0 advisories (`.security/allowlist.yaml`) | no fixed release; only the unused LangSmith and remote-graph clients import it | when orjson ships a fix, or when the entry expires (2027-01-12) |
| Lockout and rate limits are per instance | the secrets cannot be guessed; a shared store is not worth its operational cost yet | when the API runs behind a public load balancer |
| Kafka plaintext in the secure profile | the broker is on the internal network | when Kafka leaves a private network |
| Observability endpoints are plaintext | they hold no secrets; keep them on a private network | with the deployment manifests (09.02) |
| No per-tenant isolation | a single-team deployment | if FlowForge becomes multi-tenant |
