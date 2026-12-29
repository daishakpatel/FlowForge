# 00E — Canonical Contracts Reference

Single source of truth for names, schemas, enums and wire contracts. **Tasks must conform to this file.** If a task needs to change anything here it MUST update this file in the same change and record a deviation in its completion report. Section numbers are referenced by the master spec and by task files.

---

## 1. Conventions

- Go module path: `github.com/daishakpatel/flowforge`.
- IDs: ULID with prefix. DB columns are `text` holding the prefixed form (`run_01J…`) unless stated; generated in Go (`internal/ids`). Worker/attempt/fencing integers are `bigint`.
- Time: `timestamptz`, UTC, microsecond precision. Go code takes a `clock.Clock` interface (real + fake).
- JSON field naming: `snake_case`. Enum values: UPPER_SNAKE for states; lower_snake for event types (`task.attempt.failed`).
- Env var prefix `FF_`; nested with `_`. See §6.

## 2. PostgreSQL `flowforge` — core DDL (migration `0001`–`0004`)

```sql
-- 0001_core.sql
CREATE TABLE workflow_definitions (
  id            text PRIMARY KEY,                  -- wf_<ulid>
  name          text NOT NULL,
  version       integer NOT NULL CHECK (version > 0),
  definition    jsonb NOT NULL,
  created_by    text NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (name, version)
);

CREATE TABLE cluster_state (                       -- single row; scheduler epoch fence
  id            smallint PRIMARY KEY CHECK (id = 1),
  epoch         bigint NOT NULL DEFAULT 0,
  leader_id     text,
  updated_at    timestamptz NOT NULL DEFAULT now()
);
INSERT INTO cluster_state(id) VALUES (1);

CREATE TABLE workflow_runs (
  id                 text PRIMARY KEY,             -- run_<ulid>
  definition_id      text NOT NULL REFERENCES workflow_definitions(id),
  status             text NOT NULL CHECK (status IN
    ('CREATED','RUNNING','PAUSED','SUCCEEDED','FAILED','CANCELLED','NEEDS_ATTENTION')),
  input              jsonb NOT NULL DEFAULT '{}',
  idempotency_key    text,
  trigger_id         text,                          -- cron trigger that fired it
  parent_run_id      text REFERENCES workflow_runs(id),
  deadline_at        timestamptz,                   -- workflow-level timeout
  cancel_requested   boolean NOT NULL DEFAULT false,
  created_by         text NOT NULL,
  created_at         timestamptz NOT NULL DEFAULT now(),
  started_at         timestamptz,
  completed_at       timestamptz,
  leader_epoch       bigint,
  version            bigint NOT NULL DEFAULT 0      -- optimistic concurrency
);
CREATE UNIQUE INDEX uq_runs_idem ON workflow_runs(idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX ix_runs_status_created ON workflow_runs(status, created_at DESC);

CREATE TABLE workflow_tasks (
  id               text PRIMARY KEY,                -- task_<ulid>
  run_id           text NOT NULL REFERENCES workflow_runs(id) ON DELETE CASCADE,
  task_key         text NOT NULL,                   -- id inside definition
  task_type        text NOT NULL,
  queue_name       text NOT NULL DEFAULT 'default',
  status           text NOT NULL CHECK (status IN
    ('PENDING','READY','QUEUED','RUNNING','RETRY_WAIT','SUCCEEDED','FAILED','TIMED_OUT','CANCELLED','SKIPPED')),
  depends_on       text[] NOT NULL DEFAULT '{}',    -- task_keys
  run_if           text NOT NULL DEFAULT 'on_success',
  run_if_expr      text,
  config           jsonb NOT NULL DEFAULT '{}',
  input            jsonb,                           -- resolved at READY time
  result           jsonb,
  retry_policy     jsonb NOT NULL,
  timeout_seconds  integer NOT NULL,
  attempt_count    integer NOT NULL DEFAULT 0,
  available_at     timestamptz NOT NULL DEFAULT now(),
  supersedes_task_id text REFERENCES workflow_tasks(id), -- rerun linkage
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  version          bigint NOT NULL DEFAULT 0,
  UNIQUE (run_id, task_key, supersedes_task_id)
);
CREATE INDEX ix_tasks_dispatch ON workflow_tasks(queue_name, task_type, available_at) WHERE status = 'QUEUED';
CREATE INDEX ix_tasks_run ON workflow_tasks(run_id, status);
CREATE UNIQUE INDEX uq_tasks_original_key ON workflow_tasks(run_id, task_key) WHERE supersedes_task_id IS NULL; -- NULLs are distinct in the UNIQUE above (02.01)

CREATE SEQUENCE attempt_fencing_seq;
CREATE TABLE task_attempts (
  id               text PRIMARY KEY,                -- att_<ulid>
  task_id          text NOT NULL REFERENCES workflow_tasks(id) ON DELETE CASCADE,
  attempt_number   integer NOT NULL,
  worker_id        text,
  status           text NOT NULL CHECK (status IN
    ('RUNNING','SUCCEEDED','FAILED','TIMED_OUT','ABANDONED','CANCELLED')),
  fencing_token    bigint NOT NULL DEFAULT nextval('attempt_fencing_seq'),
  idempotency_key  text NOT NULL,                   -- = task_id + ':' + attempt_number
  started_at       timestamptz NOT NULL DEFAULT now(),
  deadline_at      timestamptz NOT NULL,
  last_heartbeat_at timestamptz,
  finished_at      timestamptz,
  error_code       text,
  error_message    text,
  retryable        boolean,
  result           jsonb,
  UNIQUE (task_id, attempt_number)
);
CREATE INDEX ix_attempts_running ON task_attempts(status, deadline_at) WHERE status = 'RUNNING';
CREATE INDEX ix_attempts_worker ON task_attempts(worker_id) WHERE status = 'RUNNING';

-- 0002_events_outbox_logs.sql
CREATE TABLE workflow_events (
  id             bigserial PRIMARY KEY,             -- ordering for SSE Last-Event-ID
  event_id       text NOT NULL UNIQUE,              -- evt_<ulid>
  run_id         text NOT NULL,
  task_id        text,
  event_type     text NOT NULL,
  event_version  integer NOT NULL DEFAULT 1,
  payload        jsonb NOT NULL,
  correlation_id text NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_events_run ON workflow_events(run_id, id);

CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  event_id     text NOT NULL UNIQUE,
  topic        text NOT NULL,
  key          text NOT NULL,
  envelope     jsonb NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX ix_outbox_unpublished ON outbox(id) WHERE published_at IS NULL;

CREATE TABLE task_logs (
  id          bigserial PRIMARY KEY,
  attempt_id  text NOT NULL REFERENCES task_attempts(id) ON DELETE CASCADE,
  task_id     text NOT NULL,
  run_id      text NOT NULL,
  ts          timestamptz NOT NULL,
  level       text NOT NULL CHECK (level IN ('DEBUG','INFO','WARN','ERROR')),
  message     text NOT NULL,
  fields      jsonb
);
CREATE INDEX ix_logs_attempt ON task_logs(attempt_id, id);

-- 0003_workers_security.sql
CREATE TABLE worker_observations (          -- operational snapshot; liveness authority is Raft
  worker_id text PRIMARY KEY, status text NOT NULL, capacity integer NOT NULL,
  active_tasks integer NOT NULL, task_types text[] NOT NULL, queues text[] NOT NULL,
  version text, metadata jsonb, first_seen_at timestamptz NOT NULL DEFAULT now(),
  last_seen_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE api_keys (
  id text PRIMARY KEY, name text NOT NULL, role text NOT NULL CHECK (role IN
   ('viewer','operator','admin','worker','ai-readonly')),
  secret_hash bytea NOT NULL, salt bytea NOT NULL, created_by text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz, revoked_at timestamptz
);
CREATE TABLE audit_log (
  id bigserial PRIMARY KEY, ts timestamptz NOT NULL DEFAULT now(), actor_key_id text,
  actor_role text, action text NOT NULL, resource_type text, resource_id text,
  request_id text NOT NULL, details jsonb, outcome text NOT NULL
);

-- 0004_triggers_approvals.sql
CREATE TABLE cron_triggers (
  id text PRIMARY KEY, name text NOT NULL UNIQUE, workflow_name text NOT NULL,
  workflow_version integer,                          -- null = latest
  schedule text NOT NULL, timezone text NOT NULL DEFAULT 'UTC', input jsonb NOT NULL DEFAULT '{}',
  missed_policy text NOT NULL DEFAULT 'skip' CHECK (missed_policy IN ('skip','catch_up_one')),
  enabled boolean NOT NULL DEFAULT true, next_fire_at timestamptz, last_fired_at timestamptz,
  created_by text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE approval_requests (
  id text PRIMARY KEY,                               -- apr_<ulid>
  run_id text NOT NULL REFERENCES workflow_runs(id), investigation_id text,
  action_type text NOT NULL CHECK (action_type IN ('retry_task','replay_range','cancel_run','escalate')),
  proposal jsonb NOT NULL, risk text NOT NULL CHECK (risk IN ('low','medium','high')),
  status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','APPROVED','REJECTED','EXECUTED','FAILED','EXPIRED')),
  requested_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL,
  decided_at timestamptz, decided_by text, decision_reason text,
  executed_at timestamptz, execution_result jsonb
);
CREATE TABLE investigations (                         -- FlowForge-side record of AI results
  id text PRIMARY KEY, run_id text, task_id text, question text NOT NULL,
  status text NOT NULL, result jsonb, created_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz
);
-- 0005_outbox_attempts.sql
ALTER TABLE outbox                                   -- task 05.08: publish attempts and dead letters
  ADD COLUMN attempts           integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  ADD COLUMN permanent_attempts integer NOT NULL DEFAULT 0 CHECK (permanent_attempts >= 0), -- of those, the permanent ones
  ADD COLUMN last_error         text,
  ADD COLUMN dead_at            timestamptz;                 -- dead-lettered to flowforge.dlq; published_at is set too

-- 0006_ai_approvals.sql
ALTER TABLE approval_requests                        -- task 06.06: AI proposals awaiting a decision
  DROP CONSTRAINT approval_requests_action_type_check,
  ADD CONSTRAINT approval_requests_action_type_check
    CHECK (action_type IN ('retry_task','replay_range','manual_check','none','cancel_run','escalate')),
  ADD COLUMN proposal_index integer NOT NULL DEFAULT 0 CHECK (proposal_index >= 0),
  ADD COLUMN requested_by   text    NOT NULL DEFAULT 'ai',
  ADD CONSTRAINT approval_requests_proposal_key UNIQUE (investigation_id, proposal_index);
CREATE INDEX approval_requests_status_idx ON approval_requests (status, requested_at DESC, id DESC);
CREATE INDEX approval_requests_run_idx ON approval_requests (run_id);
CREATE INDEX investigations_run_idx ON investigations (run_id, created_at DESC);

-- 0007_trace_context.sql
ALTER TABLE workflow_runs ADD COLUMN trace_context text;   -- task 08.01: W3C traceparent of the creating request

-- 0008_api_key_last_used.sql
ALTER TABLE api_keys ADD COLUMN last_used_at timestamptz;   -- task 09.01: last successful authentication (± 1 min)
```

Indexing/retention: `workflow_events`, `task_logs`, `outbox` (published) are pruned by a leader-run retention job (task 03.07) — defaults 30 d / 14 d / 3 d.

## 3. State machines

### 3.1 Task state transitions (only these are legal)

| From | To | Trigger / actor |
|---|---|---|
| PENDING | READY | all `depends_on` terminal and `run_if` satisfied (scheduler) |
| PENDING | SKIPPED | `run_if` not satisfied (scheduler) |
| PENDING | CANCELLED | run cancelled |
| READY | QUEUED | input resolved, concurrency permits (scheduler) |
| READY | FAILED | input resolution failed: non-retryable `INVALID_INPUT`, no attempt; `task.failed` carries `error_code` (scheduler, 03.02) |
| READY / QUEUED | CANCELLED | run cancelled |
| QUEUED | RUNNING | worker claim (API/PollTask) — creates attempt |
| RUNNING | SUCCEEDED | `CompleteTask` with valid fencing token |
| RUNNING | RETRY_WAIT | attempt FAILED/TIMED_OUT/ABANDONED and retries remain and error retryable |
| RUNNING | FAILED | attempt failed non-retryable or attempts exhausted |
| RUNNING | TIMED_OUT | attempt timed out and attempts exhausted (terminal) |
| RUNNING | CANCELLED | forced cancel / cancel acknowledged |
| RETRY_WAIT | QUEUED | `available_at <= now` (scheduler) |
| RETRY_WAIT | CANCELLED | run cancelled |
| FAILED / TIMED_OUT | — | terminal; remediation creates a *new* task row (`supersedes_task_id`) |

`SUCCEEDED`, `FAILED`, `TIMED_OUT`, `CANCELLED`, `SKIPPED` are terminal.

### 3.2 Attempt states
`RUNNING → SUCCEEDED | FAILED | TIMED_OUT | ABANDONED | CANCELLED`. Terminal; completion succeeds only when `status='RUNNING' AND fencing_token = $token`.

### 3.3 Run states
CREATED → RUNNING (first task queued) → SUCCEEDED (all tasks SUCCEEDED or SKIPPED, no non-handled failure) | FAILED (a task failed with no `on_failure` branch handling it, or workflow timeout) | CANCELLED | NEEDS_ATTENTION (an `AI_INVESTIGATION`/approval is pending or workflow policy `on_failure: needs_attention`). RUNNING ⇄ PAUSED. NEEDS_ATTENTION → RUNNING (rerun/approval executed) | FAILED | CANCELLED. CREATED → CANCELLED and PAUSED → CANCELLED (cancel, 03.05); PAUSED → FAILED (workflow timeout while paused, 03.05). FAILED → RUNNING (remediation rerun, ADR-008, 03.06): clears `completed_at`, event `run.resumed`.

### 3.4 `run_if` semantics
`on_success` (all deps SUCCEEDED), `on_failure` (≥1 dep FAILED/TIMED_OUT, all deps terminal), `always` (all deps terminal), `expr` (all deps terminal and boolean expression over `tasks.<key>.status|result` evaluates true; expression grammar in task 03.06, `docs/architecture/templating-and-rerun.md`; it may also read `run.input`, and `tasks.<key>` must be an ancestor, validated as issue `INVALID_REFERENCE`). A failed task whose failure is "handled" by at least one `on_failure`/`always` dependent does not by itself fail the run; the run result is FAILED iff some terminal-failed task has no handling dependent that SUCCEEDED. Refined by 06.06: an `AI_INVESTIGATION` dependent never handles a failure (it diagnoses, it does not remediate); a FAILED/TIMED_OUT task left unhandled but with an `AI_INVESTIGATION` dependent that SUCCEEDED makes the run NEEDS_ATTENTION instead of FAILED (an operator decides on the report's proposals), unless another unhandled failure or a CANCELLED task fails the run.

### 3.5 Workflow definition JSON (v1)

```json
{
  "name": "market-data-hourly", "version": 1,
  "timeout_seconds": 3600,
  "on_failure": "fail",                       // fail | needs_attention
  "concurrency": {"max_parallel_tasks": 8},
  "tasks": [{
    "id": "fetch", "type": "market-data-ingest", "queue": "market-data",
    "depends_on": [], "timeout_seconds": 120,
    "config": {"symbols": "${run.input.symbols}", "window_minutes": 5},
    "retry": {"max_attempts": 3, "strategy": "exponential",
              "initial_delay_ms": 1000, "max_delay_ms": 60000, "multiplier": 2.0, "jitter": 0.2,
              "non_retryable_errors": ["INVALID_INPUT"]},
    "run_if": "on_success"
  }]
}
```
Limits: ≤ 500 tasks, ids `^[a-z][a-z0-9_-]{0,62}$`, `timeout_seconds` 1–86400, `max_attempts` 1–20.

## 4. Error code catalog (REST/gRPC)

| Code | HTTP | gRPC | Meaning |
|---|---|---|---|
| INVALID_ARGUMENT | 400 | INVALID_ARGUMENT | Malformed/invalid request |
| INVALID_WORKFLOW | 422 | INVALID_ARGUMENT | DAG validation failed (`details[]` list) |
| UNAUTHENTICATED | 401 | UNAUTHENTICATED | Missing/invalid key |
| PERMISSION_DENIED | 403 | PERMISSION_DENIED | Role insufficient |
| NOT_FOUND | 404 | NOT_FOUND | |
| CONFLICT | 409 | ALREADY_EXISTS / ABORTED | Duplicate or version conflict |
| INVALID_STATE | 409 | FAILED_PRECONDITION | Illegal state transition |
| STALE_ATTEMPT | 409 | FAILED_PRECONDITION | Fencing token mismatch / attempt no longer RUNNING |
| PAYLOAD_TOO_LARGE | 413 | RESOURCE_EXHAUSTED | |
| RATE_LIMITED | 429 | RESOURCE_EXHAUSTED | `Retry-After` set |
| UNAVAILABLE | 503 | UNAVAILABLE | Dependency down; `Retry-After` set |
| INTERNAL | 500 | INTERNAL | Bug; message sanitized |
| NOT_LEADER | — | FAILED_PRECONDITION | Raft/leader redirect (internal; carries `leader_hint`) |
| NO_QUORUM | — | UNAVAILABLE | Raft write without quorum |

Error envelope: `{"error":{"code":"…","message":"…","details":[…],"request_id":"req_…"}}`. `details` is always an array; each entry is `{"message":"…"}` with optional `field`, `code` (a stable issue code such as `CYCLE` for `INVALID_WORKFLOW`) and `task_id` (02.04).

## 5. Raft KV contract

### 5.1 Operations (proto `coordination/v1`)
`Get(key, consistency=LINEARIZABLE|SERIALIZABLE)`, `Put(key,value,expected_version?,lease_id?)`, `Delete(key,expected_version?)`, `List(prefix,limit,consistency)`, `CAS(key, expected_version, value|delete)` (expected_version 0 = must not exist), `Txn(compare[], success[], failure[])` (≤ 8 ops), `LeaseGrant(ttl_ms, owner) → lease_id, fencing`, `LeaseKeepAlive(lease_id, token)`, `LeaseRevoke`, `IncrCounter(name) → value`, `ClusterStatus`, `Health`.
Read responses (04.04) also carry `applied_index`, `leader_now_ms` (LINEARIZABLE: the leader clock that judged lease expiry) and `stale` (SERIALIZABLE); `List` pages with `start_key` → `next_key` (≤ 1000 keys and ~2 MiB per page). Errors carry `google.rpc.ErrorInfo` metadata `leader_hint` (NOT_LEADER: leader node id), `current_version` (CONFLICT) and `result_code` (the FSM `ResultCode`, e.g. `LEASE_EXPIRED`). The Go client is `internal/raftkv/client` (`pkg/client/coordination`). `Cluster.Status` reports `state`, `peers{id,addr,reachable,match_index,lag}`, `state_hash`@`state_hash_index`, `snapshot_index`, `first_index`, `uptime_ms`; `Cluster.Health` is `READY` only with a known leader and applied within 100 entries of the leader's commit (the highest a leader has sent the node); the `Admin` service (`TransferLeader`, `SnapshotNow`, `Compact`) needs `authorization: Bearer <FF_RAFT_ADMIN_TOKEN>` (04.06).
Every mutating command carries `{client_id, request_id, ts_unix_ms}`; `ts` is stamped by the **receiving node** before proposal. The FSM dedupes by `(client_id, request_id)` (bounded LRU persisted in snapshot) so retries after timeout are safe. Every key has `version` (per-key modification counter) and `mod_index` (Raft log index).

### 5.2 Key layout

| Key | Value (JSON) | Lease-bound |
|---|---|---|
| `/cluster/scheduler/leader` | `{"node_id","epoch","since_ms"}` | yes (TTL default 10 s, renew 3 s) |
| `/counters/scheduler_epoch` | int (via IncrCounter) | no |
| `/workers/{worker_id}` | `{"capabilities":[],"queues":[],"capacity":n,"version","registered_ms","key_id","lease_token"}` (`key_id`: the registering API key; `lease_token`: the lease's fencing token, so any API instance can renew; 04.05) | yes (TTL default 15 s) |
| `/cluster/config` | versioned JSON | no |

Lease semantics: `expires_at_ms = cmd.ts_ms + ttl_ms` stored in FSM; keep-alive extends from its own `cmd.ts_ms` (`expires_at = max(expires_at, cmd.ts_ms + ttl_ms)`: renewals never accumulate and never move expiry backwards; 04.05); **the FSM never calls `time.Now()`**. A key bound to an expired lease is *reported* as expired by leader-evaluated reads (`now` = leader wall clock at ReadIndex completion) and physically deleted by a leader-proposed `LeaseExpire(lease_id, ts_ms)` command. Safety never depends on lease timing: all state mutations are fenced in Postgres (§2 `cluster_state.epoch`, `task_attempts.fencing_token`).

### 5.3 Raft defaults
Election tick 10 × 100 ms = 1 s heartbeat tick 1 (100 ms); `PreVote` and `CheckQuorum` enabled; snapshot every 10 000 applied entries (`FF_RAFT_SNAPSHOT_ENTRIES`); trailing entries kept 1 000; max inflight msgs 256; max size per msg 1 MiB; static peers via config.

## 6. Configuration / environment variables

| Var | Default | Used by |
|---|---|---|
| `FF_ENV` | `dev` (one of `dev`, `test`, `prod`) | all |
| `FF_LOG_LEVEL` / `FF_LOG_FORMAT` | `info` / `json` | all |
| `FF_PG_DSN` | `postgres://flowforge:flowforge@localhost:5432/flowforge?sslmode=disable` | api, scheduler, flowforge-migrate |
| `FF_API_HTTP_ADDR` / `FF_API_GRPC_ADDR` | `:8080` / `:9090` | api |
| `FF_API_SHUTDOWN_DELAY` | `0s` (after SIGTERM, `/readyz` answers 503 this long while requests are still served, then the listener closes and in-flight requests drain; 09.04) | api |
| `FF_ADMIN_BOOTSTRAP_KEY` | (required in prod) | api |
| `FF_AUTH_DISABLED` | `false` (`true` only in `dev`/`test`; every request runs as the dev admin) | api |
| `FF_CANCEL_GRACE` | `30s` (cancel: grace before RUNNING attempts are force-cancelled; 03.05) | api |
| `FF_API_RATE_LIMIT_RPS` | `50` (per API key; burst 2×; `worker` keys 4×) | api |
| `FF_AI_READ_RATE_LIMIT_RPS` | `30` (per `ai-readonly` key on `/internal/v1`; burst 2×; 06.02) | api |
| `FF_AI_READ_REDACT_PATTERNS` | empty (whitespace-separated RE2 patterns the internal read API masks on top of its built-in secret patterns; invalid → startup error; 06.02) | api |
| `FF_AI_BOOTSTRAP_KEY` | empty (secret; dev/test only, refused when `FF_ENV=prod`: stored at startup as the `ai-readonly` key `aiops`, the demo key Compose gives ai-ops; 06.02) | api |
| `FF_SSE_MAX_CONNECTIONS` | `200` (open `GET /api/v1/events/stream` streams; 503 beyond; 03.07) | api |
| `FF_PROCESSOR_STATS_URL` | `http://localhost:8085/stats` (the processor's `/stats`, for the market-data pipeline view; 05.09) | api |
| `FF_PROCESSOR_READY_URL` | `http://localhost:8085/readyz` (what the worker's `ENSURE_PROCESSOR` task probes; 05.10) | worker |
| `FF_RAFT_ENDPOINTS` | `raft-1:7000,raft-2:7000,raft-3:7000` | api, scheduler |
| `FF_COORDINATION` | `local` (`local`: single scheduler, always leader, worker leases in Postgres; `raft`: Raft leader election + worker leases, needs `FF_WORKER_LEASE_TTL` ≥ 3 s; 04.07) | api, scheduler |
| `FF_RAFT_NODE_ID`, `FF_RAFT_PEERS`, `FF_RAFT_DATA_DIR`, `FF_RAFT_CLIENT_ADDR`, `FF_RAFT_PEER_ADDR` | — | raft |
| `FF_RAFT_PROPOSAL_TIMEOUT` | `3s` (a write's wait for apply, within the client deadline; 04.04) | raft |
| `FF_RAFT_HTTP_ADDR` | `:8083` (`/metrics`, `/healthz`, `/readyz`; 04.04) | raft |
| `FF_RAFT_SNAPSHOT_ENTRIES` / `FF_RAFT_SNAPSHOT_TRAILING` | `10000` (≥ 50) / `1000` (> 0 and below the entries; snapshot policy, §5.3; 04.06) | raft |
| `FF_RAFT_ADMIN_TOKEN` | unset (secret; enables the `Admin` gRPC service; 04.06) | raft, `flowforge-raft` admin subcommands |
| `FF_TLS_CERT` / `FF_TLS_KEY` | unset: plain text (this service's PEM certificate and key, set together and only with `FF_TLS_CA`; served on its listeners and presented as its client certificate; 09.01) | api, raft, scheduler, worker, `flowforge-raft` admin subcommands |
| `FF_TLS_CA` | unset (the CA that verifies peers: client certificates on internal listeners, servers this service calls; 09.01) | api, raft, scheduler, worker |
| `FF_TLS_CLIENT_AUTH` | `none` (`require`: the Raft ports and the API's worker gRPC demand a certificate from `FF_TLS_CA`; the REST API never does; 09.01) | api, raft |
| `FF_ALLOW_PLAINTEXT` | `false` (`true` lifts the `FF_ENV=prod` TLS and `sslmode` rules, for a deployment whose network already encrypts; dev keys and the dev DSNs stay refused; 09.01) | api, raft, scheduler, worker |
| `X_FILE` (any secret `X`, e.g. `FF_PG_DSN_FILE`) | unset (09.01: the secret is read from this file, trailing newline trimmed; setting both `X` and `X_FILE` is an error) | every service; the AI service for its secret `AI_*` |
| `FF_SCHED_TICK` | `500ms` | scheduler |
| `FF_SCHED_HTTP_ADDR` | `:8081` (`/metrics`, `/healthz`, `/readyz`) | scheduler |
| `FF_QUEUE_LIMITS` | unset = unlimited (`queue=n,queue2=m`: max QUEUED+RUNNING tasks per queue across runs) | scheduler |
| `FF_EVENT_PUBLISHER` | `log` (`log` \| `kafka` \| `none`: the outbox relay's publisher; `kafka` from 05.08, with `FF_KAFKA_*`; 03.07) | scheduler |
| `FF_OUTBOX_MAX_ATTEMPTS` | `10` (permanent failures after which a row is dead-lettered to `flowforge.dlq`; transient failures retry indefinitely; 05.08) | scheduler |
| `FF_CRON_MISSED_GRACE` | `60s` (a cron fire later than this follows the trigger's `missed_policy`; 03.08) | scheduler |
| `FF_RETENTION_OUTBOX` / `FF_RETENTION_EVENTS` / `FF_RETENTION_TASK_LOGS` / `FF_RETENTION_IDEMPOTENCY` | `72h` / `720h` / `336h` / `24h` (published outbox rows, workflow events, task logs; Idempotency-Key lifetime; 03.07) | scheduler |
| `FF_LEADER_TTL` / `FF_LEADER_RENEW` | `10s` / `3s` | scheduler |
| `FF_SCHED_NODE_ID` | unset = the hostname (leader candidate name, raft mode; 04.07) | scheduler |
| `FF_WORKER_LEASE_TTL` / `FF_WORKER_HEARTBEAT` | `15s` / `5s` | api, worker, scheduler (recovery, 03.04) |
| `FF_WORKER_ID`, `FF_WORKER_QUEUES`, `FF_WORKER_CAPACITY`, `FF_API_GRPC_TARGET`, `FF_WORKER_TOKEN` | — | worker |
| `FF_WORKER_HTTP_ADDR` | `:8082` (`/metrics`, `/healthz`, `/readyz`) | worker |
| `FF_WORKER_SHUTDOWN_GRACE` | `30s` | worker |
| `FF_WORKER_SHUTDOWN_POLICY` | `drain` (`drain` lets running attempts finish within the grace; `abandon` hands them back at once, reported `WORKER_SHUTDOWN`, retryable; 09.04) | worker |
| `FF_WORKER_ENABLE_CRASH_HANDLER` | `false` (`true` rejected in `prod`; registers the `crash` chaos handler) | worker |
| `FF_KAFKA_BROKERS` | `localhost:9092` (Compose: `kafka:9092` in the network, `localhost:19092` from the host; 05.01) | relay, worker, processor, flowforgectl topics |
| `FF_KAFKA_CLIENT_ID` | `flowforge` (the Kafka client id; services set their own name; 05.01) | Kafka clients (`internal/kafka`) |
| `FF_KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` (one of `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`; 05.01, TLS and SASL since 09.01) | Kafka clients (`internal/kafka`) |
| `FF_KAFKA_TLS_CA` | unset (the system roots; the CA for `SSL`/`SASL_SSL`; 09.01) | Kafka clients |
| `FF_KAFKA_SASL_MECHANISM` / `FF_KAFKA_SASL_USERNAME` / `FF_KAFKA_SASL_PASSWORD` | `SCRAM-SHA-512` (one of `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`) / unset / unset (secret); required for `SASL_*` (09.01) | Kafka clients |
| `FF_PRODUCER_RATE` | `100` (ticks per second; `--rate` overrides; 05.03) | producer |
| `FF_PRODUCER_HTTP_ADDR` | `:8084` (`/metrics`, `/healthz`, `/readyz`; 05.03) | producer |
| `FF_PROCESSOR_HTTP_ADDR` | `:8085` (`/metrics`, `/healthz`, `/readyz`; 05.04) | processor |
| `FF_STREAM_GROUP` | `flowforge-processor` (the live consumer group; 05.04; the API reports its lag, 05.09; `WAIT_FOR_CATCHUP` waits on it, 05.10) | processor, api, worker |
| `FF_STREAM_BATCH_SIZE` | `500` (records per batch; 05.04) | processor |
| `FF_STREAM_BATCH_MAX_WAIT` | `200ms` (longest wait for a batch; 05.04) | processor |
| `FF_STREAM_ALLOWED_LATENESS` | `30s` (watermark = latest event time − this; FR-KAFKA-09; 05.04) | processor |
| `FF_STREAM_MAX_LATENESS` | `10m` (a closed window takes late ticks for this long; then DLQ `too_late`; 05.04) | processor |
| `FF_STREAM_PROVISIONAL_INTERVAL` | `5s` (how often the aggregator recomputes dirty windows; 05.05) | processor |
| `FF_STREAM_DIRTY_MAX` | `100000` (dirty windows at which ingest waits: backpressure; 05.05) | processor |
| `FF_STREAM_QUEUE_DEPTH` | `4` (batches each stage worker's queue holds; fetch pauses at 3/4 of the total, resumes at 1/4; 05.06) | processor |
| `FF_STREAM_DECODE_WORKERS` | `2` (decode workers (a partition always goes to the same one); 05.06) | processor |
| `FF_STREAM_PERSIST_WORKERS` | `4` (persist workers: the bound on concurrent TimescaleDB writes; 05.06) | processor |
| `FF_STREAM_COMMIT_INTERVAL` | `1s` (offsets are committed at most this often (and on revoke and shutdown); 05.06) | processor |
| `FF_SHUTDOWN_TIMEOUT` | `30s` (the drain's bound on SIGTERM and on a partition revoke; 05.06) | processor |
| `FF_STREAM_SESSION_TIMEOUT` | `45s` (Kafka group session timeout: how long a dead processor keeps its partitions (broker minimum 6s); 05.06) | processor |
| `FF_STREAM_KEEP_RAW` | `false` (`true` stores each record's value in `market_ticks.raw`, for debugging; 05.04) | processor |
| `FF_REPLAY_MAX_EVENTS_PER_SEC` | `5000` (records a replay reads, and so writes, per second; replays reuse the processor's stream settings; 05.07) | flowforgectl replay, worker (05.10) |
| `FF_MD_PG_DSN` | `postgres://md:md@localhost:5433/marketdata?sslmode=disable` | processor, api(analytics), worker (market-data tasks, 05.10), flowforge-migrate |
| `FF_AI_URL`, `FF_AI_TOKEN` | `http://ai-ops:8000` | worker; api (07.03: the operator proxy `POST /api/v1/investigations`, 503 without a token). With `FF_ENV=prod` and a token, the URL must be `https://` unless `FF_ALLOW_PLAINTEXT=true` (09.01) |
| `AI_*` (Python: `AI_LLM_PROVIDER=mock|…`, `AI_EMBED_PROVIDER`, `AI_FLOWFORGE_URL`, `AI_FLOWFORGE_TOKEN`, `AI_PROM_URL`, `AI_DB_URL`; added by 06.01: `AI_MODE=mock|live`, `AI_EMBED_DIM`, `AI_LLM_MODEL`, `AI_EMBED_MODEL`, `AI_OPENAI_BASE_URL`, `AI_OPENAI_API_KEY`, `AI_MAX_TOKENS`, `AI_MAX_TOOL_CALLS`, `AI_TIMEOUT_S`, `AI_LOG_LEVEL`; added by 06.03: `AI_KB_PATH`, the knowledge-base corpus directory; added by 09.01: `AI_FLOWFORGE_CA`, the CA for an `https` `AI_FLOWFORGE_URL`) | `AI_MODE=mock` | ai-ops |
| `FF_AI_SERVICE_KEY` (06.01) | — (unset: every `/ai/v1` call is 401) | ai-ops; the bearer key callers present, i.e. the worker's `FF_AI_TOKEN` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4317` | all |
| `FF_OTEL_SAMPLER` (08.01) | unset: `1` (every new trace), or `0.1` when `FF_ENV=prod` (a number from 0 to 1; parent-based, so a sampled caller's trace is always continued; `0` keeps none) | all Go services |
| `FF_PPROF_ENABLED` (09.03) | `false`; `true` serves `net/http/pprof` under `/debug/pprof/` on the service's HTTP listener (unauthenticated, so refused when `FF_ENV=prod`) | all Go services |
| `FF_DEV_PG_PORT` / `FF_DEV_MD_PORT` | `5432` / `5433` | `docker-compose.yml` host ports (local dev only) |
| `FF_DEV_JAEGER_PORT` (08.01) | `16686` | `docker-compose.yml`: Jaeger's UI and query API host port, profile `observability` (local dev only) |
| `FF_DEV_PROMETHEUS_PORT` / `FF_DEV_GRAFANA_PORT` (08.02) | `9090` / `3000` | `docker-compose.yml`: Prometheus's and Grafana's host ports, profile `observability` (local dev only) |
| `FF_DEV_GRAFANA_PASSWORD` (08.02) | `admin` | `docker-compose.yml`: Grafana's admin password; anonymous users are viewers (local dev only) |
| `FF_DEV_ALERTMANAGER_PORT` (08.03) | `9093` | `docker-compose.yml`: Alertmanager's host port, profile `observability` (local dev only) |
| `FF_DEV_AI_OTLP_ENDPOINT` (08.01) | unset | `docker-compose.yml`: the AI service's OTLP/HTTP endpoint; `make trace-up` sets `http://jaeger:4318` (local dev only) |
| `FF_DEV_WEB_PORT` (09.02) | `8088` | `docker-compose.yml`: the dashboard's host port, profile `ui` (local dev only) |
| `FF_VERSION` / `FF_COMMIT` (09.02) | `dev` / `unknown` | `docker-compose.yml`: the version and commit stamped into the images (build args `VERSION`, `COMMIT`); `make stack-up` and `make demo` pass `git describe` and the short commit |
| `FF_HEALTH_URL` (09.02) | the service's own `http://127.0.0.1:<port>/readyz` (image build arg `HEALTH_URL`; empty for `flowforge-migrate` and `flowforgectl`) | `flowforge-healthcheck`, the Go images' `HEALTHCHECK`: exit 0 only on a 2xx; an `https://` URL is verified against `FF_TLS_CA` |
| `FF_WEB_RESOLVER` (09.02) | `127.0.0.11` (Docker's embedded DNS) | `deploy/docker/Dockerfile.web`: the DNS server nginx resolves `FF_WEB_API_UPSTREAM` with, per request |
| `FF_DEMO_SKIP_UP` (09.02) | unset | `scripts/demo/demo.sh`: `1` runs the demo on the stack that is already up (tooling only) |
| `FF_CLONE_URL` / `FF_CLONE_REF` (09.02) | this checkout / its `HEAD` | `scripts/ci/fresh-clone-check.sh`: what to clone and check out (tooling only) |
| `FF_TEST_PG_DSN` / `FF_TEST_MD_DSN` | unset (start containers) | `internal/testutil`: admin DSN (URL form) of an existing server (tests only) |
| `FF_FAILPOINTS` | unset (test builds with tag `failpoint` only: `name=error|panic,…`) | crash-consistency tests (03.04) |
| `FF_TEST_REQUIRE_DOCKER` | unset (skip without Docker) | `internal/testutil`: fail instead of skip when containers can't start (tests only; CI sets it) |
| `FF_FAULT_RESULTS` / `FF_FAULT_CONTAINERS` / `FF_FAULT_ARTIFACTS` | unset (no results file / in-process scenarios only / temp dir) | `test/fault/raft` (tests only, 04.08): results file, run the container-level scenarios (`1`), where non-linearizable histories are kept |
| `FF_WEB_API_URL` (07.01) | `http://127.0.0.1:8080` | `web/vite.config.ts`: the API the dashboard's dev and preview servers proxy `/api` to (local dev only) |
| `FF_WEB_API_UPSTREAM` (07.01) | `http://api:8080` | `deploy/docker/Dockerfile.web`: the API nginx proxies `/api` to (Compose sets `http://flowforge-api:8080`) |
| `FF_WEB_E2E_KEY` / `FF_WEB_E2E_BASE_URL` (07.01) | unset (smoke test skipped) / the Vite dev server | `web/e2e` (Playwright only): an operator or admin key for the smoke flow (`make web-e2e` passes the dev Compose admin key); a dashboard already running to test instead |
| `FF_WEB_E2E_COMPOSE` / `FF_WEB_E2E_SCREENSHOTS` / `FF_WEB_E2E_MD_PAUSE` / `FF_WEB_E2E_MD_RESUME` (07.02) | unset (the chaos and market-data specs skip; no screenshots) | `web/e2e` (Playwright only): the Compose command the cluster chaos tests kill and restart services with (e.g. `docker compose --profile ha`); a folder for the guide's screenshots; shell commands that pause and resume a market-data processor |
| `FF_E2E_UI` / `FF_WEB_E2E_AI_DEFINITION` (07.03) | unset (the dashboard incident loop skips) | tooling only: `FF_E2E_UI=1` runs `TestUIIncidentLoop` (`make test-e2e-ui`, with `FF_E2E_AI_SERVICE=1`), which starts the 06.07 stack and runs `web/e2e/incident-loop.spec.ts` with `FF_WEB_E2E_AI_DEFINITION` set to the registered `market-data-demo` definition id |
| `FF_BENCH_WARMUP` / `FF_BENCH_DURATION` / `FF_BENCH_REPS` / `FF_BENCH_TRIALS` / `FF_BENCH_EVENTS` / `FF_BENCH_OUT` / `FF_BENCH_COMMIT` / `FF_BENCH_PROFILE` / `FF_BENCH_REPORT` (09.03) | `60s` / `5m` / `3` / `20` / `1000000` / `docs/testing/results` / unset / unset / `docs/testing/performance-report.md` | tooling only: `test/load.FromEnv` and `scripts/bench/run-all.sh` for the load scenarios (`test/e2e/load_*_test.go`, tags `e2e,load`): warm-up and measured window per rep, reps per scenario, failover trials per rep, the L5b backlog, where results go, the commit stamped on them, a directory for CPU and heap profiles (sets `FF_PPROF_ENABLED=true` on the services) and the report `run-all.sh` renders; see `docs/testing/benchmark-methodology.md` |
| `FF_RESTORE_RESTART` / `FF_BACKUP_CHECK_DIR` (09.05; recorded in 10.01) | `1` / `tmp/backup-check` | tooling only: `scripts/ops/restore.sh` restarts the services it stopped unless `0`; the work directory of `scripts/ops/backup-restore-check.sh` |
| `FF_K8S_VERSION` / `FF_K8S_CLUSTER` / `FF_K8S_NODE_IMAGE` / `FF_K8S_KEEP` / `FF_K8S_SKIP_BUILD` / `FF_K8S_PORT` (09.06) | `1.37.0` / `flowforge` / kind v0.33.0's node image / unset / unset / `18080` | tooling only: `deploy/k8s/validate.sh` (schema version) and `deploy/k8s/kind.sh` (cluster name, node image, keep the cluster after the smoke, skip the image build, the API port-forward's local port) |

Config precedence: defaults < config file (optional `FF_CONFIG_FILE`) < env. Secrets never logged (§ redaction). Loader, file format and validation rules: `docs/configuration.md` (task 01.03).

## 7. Kafka contract

| Topic | Key | Partitions (dev) | Retention | Purpose |
|---|---|---|---|---|
| `market.ticks` | symbol | 6 | 7 d | validated ticks |
| `market.invalid` | event_id or symbol | 3 | 14 d | DLQ (reason header) |
| `market.aggregates` | symbol | 6 | 7 d (`cleanup.policy=compact,delete`) | emitted aggregate updates (informational) |
| `flowforge.workflow-events` | run_id | 3 | 7 d | run lifecycle |
| `flowforge.task-events` | run_id | 3 | 7 d | task/attempt lifecycle (keyed by run for ordering) |
| `flowforge.dlq` | run_id | 3 | 14 d | outbox events the relay could not publish after its retries: the original envelope, headers `event_id`, `dlq_reason`, `source_topic`, `attempts`, and `value_dropped` when it was too large to carry (05.08; topic added by 05.01) |

Topics are created by `make topics` from `deploy/kafka/topics.yaml` (05.01), which must match this table; the broker never auto-creates topics. Replication factor 1 in dev.

Envelope (JSON Schema `schemas/events/envelope.v1.schema.json`; Go type `pkg/events.Envelope[T]`, validator `pkg/events.Registry`; schema names, payload schemas and compatibility test in `docs/architecture/event-schemas.md`, 05.01). Every record value on every topic is this envelope; workflow events validate against `flowforge_event.v1`, and each `event_type`/`event_version` known to `envelope.v1` has its payload schema (`workflow_*.v1`, `market_tick.v1`, `market_aggregate.v1`, `market_invalid.v1`):
```json
{"event_id":"evt_…","event_type":"task.attempt.failed","event_version":1,
 "occurred_at":"2026-11-02T14:30:00Z","producer":"flowforge-api",
 "correlation_id":"run_…","aggregate_id":"task_…","trace":"00-<traceid>-<spanid>-01",
 "payload":{…}}
```
Event types: `run.created|started|paused|resumed|succeeded|failed|cancelled|needs_attention`, `task.ready|queued|started|succeeded|failed|retry_scheduled|timed_out|cancelled|skipped`, `task.attempt.started|succeeded|failed|timed_out|abandoned`, `approval.requested|decided|executed`, `worker.registered|lost`, `scheduler.leader_changed`. Compatibility: additive optional fields only within a version; breaking change = new `event_version` and parallel schema file.
Delivery (03.07): the outbox relay publishes **at least once**, in outbox id order per key (`run_id`); a message can be re-published after a lost acknowledgement or a relay crash, so consumers **dedupe on `event_id`** (also sent as the `event_id` header). Each run event also sends `NOTIFY ff_events` (empty payload) in its transaction, which wakes the SSE stream `GET /api/v1/events/stream`: `id:` = `workflow_events.id`, `event:` = `event_type`, `data:` = this envelope.

Market tick payload (`market.ticks` value, schema `market_tick.v1`): `{event_id,symbol,event_time,ingested_at,price,size,source,sequence}`; `event_id` for synthetic data = `sha1(source|symbol|sequence|event_time)` hex; symbol regex `^[A-Z]{1,6}(\.[A-Z])?$`; price > 0; size > 0; `event_time` not > now+5 s.

## 8. Worker gRPC (`proto/worker/v1/worker.proto`) — shape

```proto
service WorkerService {
  rpc Register(RegisterRequest) returns (RegisterResponse);          // worker_id, task_types[], queues[], capacity, version
  rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);       // worker_id, running[{attempt_id, fencing_token, progress}] → {cancel_attempt_ids[], lease_ttl_ms, server_time, stale_attempt_ids[]}
  rpc PollTask(PollTaskRequest) returns (PollTaskResponse);          // worker_id, free_capacity, wait_ms (≤30000) → tasks[] (at most free_capacity; empty on timeout)
  rpc CompleteTask(CompleteTaskRequest) returns (CompleteTaskResponse); // attempt_id, fencing_token, result_json
  rpc FailTask(FailTaskRequest) returns (FailTaskResponse);          // attempt_id, fencing_token, error_code, message, retryable
  rpc ShipLogs(stream LogLine) returns (ShipLogsResponse);           // attempt_id, fencing_token, ts, level, message, fields
  rpc Deregister(DeregisterRequest) returns (DeregisterResponse);
}
message Task { string task_id; string attempt_id; int32 attempt_number; string task_type;
  bytes input_json; google.protobuf.Timestamp deadline; int64 fencing_token;
  string idempotency_key; string correlation_id; string traceparent; }
```
Auth: `authorization: Bearer <worker token>` metadata (role `worker`). Stale token → `FAILED_PRECONDITION` with `STALE_ATTEMPT` detail; workers MUST abort the attempt locally.

## 9. REST routes (OpenAPI source of truth: `api/openapi/flowforge.v1.yaml`)

| Method | Path | Min role |
|---|---|---|
| POST/GET | `/api/v1/workflows` | operator / viewer |
| GET | `/api/v1/workflows/{id}` ; `/api/v1/workflows/by-name/{name}?version=` | viewer |
| POST | `/api/v1/workflows/{id}/runs` (header `Idempotency-Key`) | operator |
| GET | `/api/v1/runs` (filters: status, workflow, since, until, cursor) ; `/api/v1/runs/{run_id}` | viewer |
| POST | `/api/v1/runs/{run_id}/cancel` `…/pause` `…/resume` `…/retry` `…/rerun` | operator |
| GET | `/api/v1/runs/{run_id}/tasks` (`?include_superseded=true`: every rerun generation; default head instances only, 03.06) ; `/api/v1/runs/{run_id}/events` | viewer |
| GET | `/api/v1/tasks/{task_id}` ; `/attempts` ; `/api/v1/attempts/{attempt_id}` (07.03: one attempt, so an AI evidence ref `attempt:`/`log:` finds its task) ; `/api/v1/attempts/{attempt_id}/logs` (since 07.02 an `/api/v1` attempt carries its `fencing_token`, a sequence number and not a credential; `/internal/v1` attempts omit it) | viewer |
| GET | `/api/v1/workers` ; `/api/v1/cluster/status` | viewer |
| CRUD | `/api/v1/triggers` | admin (read: viewer) |
| GET/POST | `/api/v1/approvals` ; `/api/v1/approvals/{id}` ; `POST …/{id}/approve|reject` | viewer / operator |
| POST/GET | `/api/v1/investigations` ; `/{id}` (proxy to AI + record) | operator / viewer |
| GET | `/api/v1/marketdata/ohlcv` ; `/freshness` ; `/lag` ; `/symbols` ; `/pipeline` (05.09) | viewer |
| GET | `/api/v1/marketdata/quality?symbol=&window=&from=&to=` → the 05.09 quality check's report on one symbol (07.02; the Market Data page; ≤ 7 days, the last hour by default; 503 without market data) | viewer |
| GET | `/internal/v1/marketdata/ohlcv` ; `/symbols` ; `/freshness` ; `/lag` ; `/pipeline` (05.09; at most 200 rows over 24 h; since 06.02 in the internal envelope below) | ai-readonly |
| CRUD | `/api/v1/api-keys` ; `POST /api/v1/api-keys/{key_id}/rotate` → a replacement key, shown once; the old key expires after `overlap_seconds` (default 3600, ≤ 7 days) (09.01) | admin |
| GET | `/api/v1/me` → `{key_id, name, role}` of the calling key (07.01; the dashboard's login and navigation) | viewer |
| GET | `/api/v1/events/stream` (SSE) | viewer |
| GET | `/healthz` `/readyz` `/metrics` `/openapi.json` | none (metrics: network-restricted) |
| GET | `/internal/v1/runs/{id}` `/runs/{id}/tasks` `/tasks/{id}/attempts` `/attempts/{id}/logs` `/workers/{id}` `/cluster/status` `/runs?since=&until=&status=&workflow=` | ai-readonly |
| GET | added by 06.02: `/internal/v1/runs/{id}/events` `/workers` `/kafka/lag` `/db/health` `/definitions/{name}` `/evidence/{ref}` | ai-readonly |

Approvals and AI reports (06.06; `docs/architecture/ai-approvals.md`): `GET /approvals?status=&run_id=&investigation_id=` and `GET /approvals/{approval_id}` → `Approval{id, run_id, investigation_id, proposal_index, action_type, proposal, risk, status, requested_by, requested_at, expires_at, decided_at, decided_by, decision_reason, executed_at, execution_result}`; `POST /approvals/{approval_id}/approve` `{reason?}` approves a PENDING request and executes it at once, answering 200 with the request as recorded afterwards (`EXECUTED`, or `FAILED` with `execution_result.error` when the executor refused it); a transient execution error (database, deadline) records nothing and answers 503 `UNAVAILABLE` with `Retry-After: 60`, leaving the request `APPROVED`; approving an `APPROVED` request again executes it once it has been `APPROVED` over 60 s (claimed by a conditional update), and otherwise returns it unchanged, as does approving an `EXECUTED`/`FAILED` one; `POST …/reject` `{reason}` (required, ≤ 1000 characters); deciding a REJECTED/EXPIRED request (or approving a REJECTED one) is 409 `INVALID_STATE`. A PENDING request expires 24 h after it was made (`EXPIRED`, recorded as `approval.decided`), checked whenever approvals are read or decided. `GET /investigations?run_id=` and `GET /investigations/{investigation_id}` (viewer) serve the stored reports, `Investigation{id, run_id, task_id, question, status, result, created_at, completed_at}`; `POST /investigations` `{run_id, question?}` (operator, 07.03; optional `Idempotency-Key` ≤ 128 characters) is the operator proxy: FlowForge sends the request to the AI service (`FF_AI_URL`, `FF_AI_TOKEN`; 503 `UNAVAILABLE` without a token or when the service cannot be reached, 400 `INVALID_ARGUMENT` when it refuses the request, and then nothing is recorded), records the investigation `pending` with `task_id` null and answers 202 with it and a `Location`; the same caller, run and key give the same investigation. The API stores a finished one within about 5 s (a loop on every replica), with the result (an unreadable one as `failed` with the reason in `limitations`) and the approval requests its proposals make, once; one still unfinished 30 minutes after it was requested is stored as `failed`. Reading one investigation before then asks the AI service and carries its status (`pending`, `running`); a list shows what is stored. The `AI_INVESTIGATION` task result keeps `{investigation_id, status, summary, report_ref, approval_ids[], skipped_proposals[]?, report_error?}`; the attempt keeps the worker's full result. Only `retry_task`, `replay_range`, `manual_check` and `none` become requests; `retry_task` `{task_id}` reruns that task when the run is FAILED/NEEDS_ATTENTION and the task is its current FAILED/TIMED_OUT row; `replay_range` `{from, to, symbols?}` (≤ 24 h) starts the `market-data-replay` workflow with the approval as idempotency key; the others are acknowledged. Task error codes of `AI_INVESTIGATION`: `AI_UNAVAILABLE` (retryable), `AI_TIMEOUT` (retryable), `AI_REQUEST_REJECTED`, `AI_REPORT_TOO_LARGE`, `AI_INVESTIGATION_FAILED` (the investigation ended `failed`), `INVALID_INPUT`. A rerun (03.06) also replaces a succeeded `AI_INVESTIGATION` below the rerun tasks, so a new failure gets a new report.

`GET /api/v1/cluster/status` (04.07) → `{coordination: local|raft, scheduler: {leader_id, epoch, since, fenced_epoch}, raft: null | {available, leader_id, term, commit_index, nodes: [{id, addr, reachable, match_index, lag}]}, workers: {alive}, fetched_at}`; a part whose source is down is `null` (`raft.available` false), never an error. The `/internal/v1/cluster/status` alias is mounted by 06.02.

**Internal read API (06.02; guide `docs/api/internal-read-api.md`).** `/internal/v1/**` is GET only and for role `ai-readonly` alone (an exact match: admin is refused too); any other method on it is 403 `PERMISSION_DENIED` after authentication. `internal.v1.yaml` is a subset generated from `flowforge.v1.yaml` (`openapi.Internal`; drift test in `make openapi-check`), which stays the source of truth. Every response's `data` is redacted (secret-like keys and values, plus `FF_AI_READ_REDACT_PATTERNS`; the envelope never is), bounded, read in a READ ONLY transaction with `statement_timeout` 2 s (a timeout is 503 `UNAVAILABLE`), and sent with `Cache-Control: no-store`.
- Single fact: `{data, evidence_ref, source, fetched_at}` plus header `X-FlowForge-Evidence-Ref`; list: `{items: [{evidence_ref, data}], next_cursor, source, fetched_at}`; `source ∈ {postgres, timescaledb, kafka, stream, coordination}`.
- Evidence refs (stable, parsed by `internalread.ParseRef`): `run:<id>` `task:<id>` `attempt:<id>` `worker:<id>` `definition:<definition_id>` `event:<run_id>:<event_id>` `log:<attempt_id>:<first>-<last>` (1-based per-attempt line offsets, at most 500 lines) `ohlcv:<SYMBOL>:<1m|5m>:<unix_first>-<unix_last>` (window starts, at most 24 h) `snapshot:<cluster|db|lag|freshness|pipeline|symbols>`. `GET /internal/v1/evidence/{ref}` returns the record a ref names as a fact with that ref; a snapshot ref resolves to the current view, not the one first cited. An unknown, malformed or out-of-bounds ref is 404.
- Logs: `?tail=` or `?cursor=` (not both), `?since=`, `?limit=` (default 100, at most 500 lines and 64 KiB of lines, but always at least one line) → `{attempt_id, lines: [{offset, id, ts, level, message, fields}], truncated, next_cursor}`.
- Audit: one `audit_log` row with `action = 'AI_READ'`, `resource_type = 'investigation'` per (key, `X-FlowForge-Investigation-ID`) pair (header `^[A-Za-z0-9._-]{1,64}$`; sampled in memory, at most 10000 pairs); every call is logged at debug; as on `/api/v1`, a denied request also gets its per-request row.

Pagination: `?limit=50&cursor=<opaque>` → `{items:[…], next_cursor}`.

## 10. AI service REST (`/ai/v1`)
`POST /investigations` `{investigation_id?, question, run_id?, workflow_name?, time_range?, requested_by}` → 202 `{investigation_id,status}` (idempotent by id); `GET /investigations/{id}` → status + result; `POST /knowledge/ingest` `{paths[]|documents[]}`; `GET /knowledge/search?q=&tags=&limit=`; `GET /healthz`. Added by 06.01 (compatible): `GET /investigations?limit=` → `{items[], next_cursor}` (newest first), `POST /knowledge/reindex` (re-embed after a dimension change), `GET /readyz`, `GET /metrics`; every `/ai/v1` route needs `Authorization: Bearer <FF_AI_SERVICE_KEY>`; an investigation's status before its result is `pending` or `running`; errors use the §4 envelope, plus the AI-service-only code `NOT_IMPLEMENTED` (501) for a route whose feature has not landed yet. It is not in the §4 catalog, which is FlowForge's (`internal/apperrors`). **No approvals endpoint** (FlowForge owns approvals — resolution R11). Knowledge routes (06.03; `docs/architecture/ai-kb.md`): `POST /knowledge/ingest` takes `paths[]` (files or directories relative to `AI_KB_PATH`) and/or `documents[]` (`{doc_id, title, type, tags[], version, content}`, at most 100 each), upserted idempotently; an empty body syncs the whole corpus at `AI_KB_PATH` and deletes documents gone from it (503 when `AI_KB_PATH` is unset); it answers the run `{id, source, status, docs_seen, docs_written, docs_deleted, chunks_inserted, chunks_updated, chunks_unchanged, chunks_deleted, error, started_at, finished_at}`; an invalid document or path is 400. `GET /knowledge/search?q=&tags=a,b&type=&doc_id=&limit=` (limit 1–50, default 5; a hit's document has every tag) → `{items[]}`, each `{doc_id, title, path, type, tags, version, section, chunk_index, content, content_hash, score}`, best first, `score` in (0, 1]. `POST /knowledge/reindex` re-embeds every stored chunk → `{chunks}`. Investigation tools (06.04, in-process, `aiops.tools`; `docs/architecture/ai-guardrails.md`): twelve GET-only tools over `/internal/v1` and the knowledge base, `get_workflow_run`, `get_task_attempts`, `get_attempt_logs`, `get_worker_status`, `get_scheduler_leader`, `get_cluster_status`, `get_kafka_lag`, `get_pipeline_metrics`, `get_market_freshness`, `get_db_health`, `search_runbooks`, `get_definition`; each returns `ToolResult{tool, ok, data, evidence_refs[], truncated, error{code, message}?, source, fetched_at}` and never raises (codes `not_allowed`, `invalid_argument`, `budget_exceeded`, `unauthorized`, `not_found`, `rate_limited`, `unavailable`, `timeout`, `bad_response`, `internal`); evidence refs are FlowForge's (§9) plus `kb:<doc_id>#<chunk_index>` for knowledge-base chunks, with `source` `kb`; per-investigation budget `AI_MAX_TOOL_CALLS` (default 12) calls, 256 KiB of evidence, 120 s. Investigations (06.05; `docs/architecture/ai-investigation-graph.md`): `POST /investigations` runs the LangGraph investigation in the background once the investigation is stored (statuses `pending` → `running` → a terminal status; `GET /investigations/{id}` polls it); the same `investigation_id` never runs twice once it has a result; at startup the service resumes pending and running investigations from the beginning; the nodes are `parse_request`, `fetch_run_context`, `inspect_failed_tasks`, `inspect_logs`, `inspect_workers_and_cluster`, `inspect_stream_health`, `retrieve_runbooks`, `analyze_evidence`, `evaluate_sufficiency` (at most 2 retries), `generate_recommendations`, `validate_report` (at most one model repair), `finalize_report`; prompts are versioned files and every result carries `prompt_version`; incident fixtures are `services/aiops/eval/incidents/*.json` (`{name, description, now, request, flowforge{path: body}, flowforge_status{path: status}, kb[], llm[], expect}`). Added by 07.03 (compatible): every stored result carries `mode` (`mock` or `live`, the service's `AI_MODE`), which the dashboard shows.

Investigation result JSON Schema is `services/aiops/schemas/investigation_result.schema.json` (task 06.05); shape = v1.0 §11.7 plus `evidence[]` (`{ref_id, tool, params, retrieved_at, excerpt_hash}`), every `observed_facts[].evidence_ref` ∈ `evidence[].ref_id`, `status ∈ {completed, insufficient_evidence, failed}`, `proposals[]` (`{action_type, params, risk, rationale, requires_approval}` — `requires_approval` is always `true` for write-capable actions and enforced server-side by FlowForge regardless of AI output). Added by 06.05 (compatible; `make ai-schema` writes the file): `action_type` ∈ {`retry_task`, `replay_range`, `manual_check`, `scale_workers`, `none`} (the first three change something), `risk` ∈ {`low`, `medium`, `high`}, `requires_approval` is `true` for every proposal, `proposals[].evidence_refs[]` ⊆ `evidence[].ref_id`, `observed_facts[].id`, `hypotheses[].{supporting_fact_ids[] (fact ids), contradicting[]}`, optional `insufficient_evidence{missing[]}`, `usage{tool_calls, tokens, duration_ms}` and `prompt_version`; `excerpt_hash` = the first 16 hex of SHA-256 over the tool's data as sorted JSON; an `insufficient_evidence` or `failed` result has no proposals.

## 11. Observability contract

Metric names (prefix per component; labels low-cardinality only: `queue`, `task_type`, `status`, `outcome`, `node`, `topic`, `partition`, `group`, plus the labels the metrics below use: `route`, `method`, `code`, `peer`, `reason`, `stage`, `kind`, `tool`, `disposition`, `result`, `symbol`; enforced by `obs.AllowedLabels()`, task 01.04):
- API: `flowforge_http_requests_total{route,method,code}`, `flowforge_http_request_duration_seconds`.
- Scheduler: `flowforge_scheduler_is_leader`, `flowforge_scheduler_epoch`, `flowforge_scheduler_tick_duration_seconds`, `flowforge_scheduler_queue_depth{queue}`, `flowforge_tasks_total{status}`, `flowforge_tasks_retried_total`, `flowforge_workflows_started_total`, `flowforge_workflows_completed_total{status}`, `flowforge_workflow_duration_seconds`, `flowforge_task_duration_seconds{task_type}`, `flowforge_outbox_backlog`, `flowforge_outbox_publish_lag_seconds`, `flowforge_stale_attempt_rejections_total`.
- Workers: `flowforge_workers_registered`, `flowforge_worker_active_tasks`, `flowforge_worker_lease_renewal_failures_total`, `flowforge_worker_lease_expired_total`.
- Raft: `flowforge_raft_is_leader`, `_term`, `_commit_index`, `_applied_index`, `_proposals_pending`, `_peer_unreachable{peer}`, `_snapshot_total`, `_apply_duration_seconds`, `_write_duration_seconds`.
- Streaming: `marketdata_events_consumed_total`, `marketdata_events_invalid_total{reason}`, `marketdata_events_deduplicated_total`, `marketdata_events_late_total`, `marketdata_processing_latency_seconds`, `marketdata_consumer_lag{topic,partition,group}`, `marketdata_batch_size`, `marketdata_channel_queue_depth{stage}`, `marketdata_db_write_latency_seconds`, `marketdata_last_event_timestamp_seconds`, `marketdata_consumer_paused`.
- AI: `flowforge_ai_investigations_total{outcome}`, `flowforge_ai_investigation_duration_seconds`, `flowforge_ai_tool_calls_total{tool,outcome}`, `flowforge_ai_retrieval_results`, `flowforge_ai_llm_tokens_total{kind}`.

### 11.1 Metric additions and canonical names (supersede any conflicting name above)
- Streaming metrics use the prefix `flowforge_stream_*` (replacing the `marketdata_*` names): `flowforge_stream_ticks_inserted_total`, `flowforge_stream_duplicates_total`, `flowforge_stream_dlq_events_total{reason}`, `flowforge_stream_batch_failures_total{stage}` (poll, dlq, db, sink; 05.04; backpressure waits are not counted), `flowforge_stream_late_events_total{disposition}` (recompute, dlq), aggregator (05.05): `flowforge_stream_windows_marked_total`, `flowforge_stream_aggregates_total{result}` (open, final, unchanged, error), `flowforge_stream_aggregate_events_total{result}` (ok, error), `flowforge_stream_aggregator_cycles_total{result}`, `flowforge_stream_cascade_windows_total`, `flowforge_stream_dirty_windows`, `flowforge_stream_recompute_seconds`, `flowforge_stream_lag{partition}`, `flowforge_stream_freshness_seconds{symbol}` (05.09: per-symbol series only while at most 50 symbols are seen, since no universe is configured; the overall freshness is always `symbol="all"`; both gauges refreshed by the processor every 15 s), `flowforge_stream_backpressure_active`, stages (05.06): `flowforge_stream_backpressure_pauses_total`, `flowforge_stream_queued_batches`, `flowforge_stream_commits_total{result}` (ok, error), `flowforge_stream_db_write_seconds`; producer: `flowforge_producer_events_total{result}`, `flowforge_producer_publish_latency_seconds`.
- Outbox: `flowforge_outbox_backlog`, `flowforge_outbox_oldest_age_seconds`, `flowforge_outbox_publish_failures_total`, `flowforge_outbox_dead_letters_total` (05.08).
- Cron (03.08): `flowforge_cron_fires_total{outcome}` (`outcome` = `fired`, `replayed`, `skipped`, `failed`).
- Retention (03.07): `flowforge_retention_deleted_rows_total{kind}` (`kind` = `outbox`, `workflow_events`, `task_logs`, `idempotency_keys`).
- Audit: `flowforge_audit_write_failures_total` (02.05; audit rows that could not be written while the request proceeded).
- Worker gRPC: `flowforge_grpc_requests_total{method,code}`, `flowforge_grpc_request_duration_seconds{method}` (03.01).
- Leader loops (03.04): `flowforge_loop_errors_total{loop}` (`scheduler`, `timeout`, `recovery`); the label `loop` joins the allowed labels.
- Worker runtime (03.03): `flowforge_worker_task_outcomes_total{outcome}` (`succeeded`, `failed`, `cancelled`, `shutdown`, `stale`, `report_failed`), `flowforge_worker_log_lines_dropped_total`.
- Coordination: `flowforge_leader_changes_total`, `flowforge_raft_leader_changes_total`.
- Raft KV server (04.04): `flowforge_raft_requests_total{method,code}`, `flowforge_raft_request_duration_seconds{method}`, `flowforge_raft_read_index_duration_seconds`, `flowforge_raft_leases_swept_total{outcome}` (`outcome` = `expired`, `error`).
- Tracing: dropped-span counter `flowforge_otel_dropped_spans_total`.
- AI service HTTP and providers (06.01): `flowforge_ai_http_requests_total{method,route,status}`, `flowforge_ai_http_request_duration_seconds{route}`, `flowforge_ai_provider_calls_total{provider,outcome}` (`outcome` = `ok`, `retryable`, `permanent`; `provider` = the provider name, a closed set: `mock`, `scripted`, `anthropic`, `openai_compat`, `openai`, `hash`); the label `provider` joins the allowed labels.
- AI investigations (06.05): `flowforge_ai_investigations_total{outcome}` (`outcome` = `completed`, `insufficient_evidence`, `failed`), `flowforge_ai_investigation_duration_seconds`, `flowforge_ai_llm_tokens_total{kind}` (`kind` = `input`, `output`).
- Approvals (08.02): `flowforge_approvals_total{status}` (API; `status` = `APPROVED`, `REJECTED`, `EXPIRED`, `EXECUTED`, `FAILED`, counted once when the transaction that set it commits).
- AI tools (06.04): `flowforge_ai_tool_calls_total{tool,outcome}` (`tool` = one of the twelve tool names or `unknown`; `outcome` = `ok` or a `ToolResult` error code), `flowforge_ai_tool_call_duration_seconds{tool}`.
- 08.02 reconciliation (code against this section): `flowforge_tasks_retried_total` counts retries dispatched (the scheduler's `RETRY_WAIT` → `QUEUED`); `flowforge_workers_registered` (ACTIVE workers, set by the leader's recovery loop each pass) and `flowforge_worker_lease_expired_total` (workers marked `LOST`) come from the scheduler's recovery loop; `flowforge_task_duration_seconds{task_type}` is the worker's handler run time (`task_type` = a registered handler's type; a task with no handler is not observed), not the scheduler's. `flowforge_ai_provider_calls_total` is counted by every provider call (it was registered but never counted before 08.02). The AI service exports no `<name>_created` series.
- Database and approvals (08.03, for the alerts): `flowforge_db_query_duration_seconds` (histogram, no labels), `flowforge_db_pool_acquired_connections`, `flowforge_db_pool_max_connections` (gauges), `flowforge_db_pool_empty_acquires_total`, `flowforge_db_pool_empty_acquire_wait_seconds_total` (counters), all from pgxpool on the API, scheduler and processor; `flowforge_approvals_pending`, `flowforge_approvals_oldest_pending_age_seconds` (API gauges, refreshed every 15 s).
- Alerts (08.03): `deploy/prometheus/alerts.yml`, severity `page` or `ticket`, each with a `summary` and a `runbook_url` under `docs/runbooks/`, every expression on catalogue metrics, every alert unit-tested firing and not firing (`make test-alerts`); catalogue and rationale in `docs/architecture/alerting.md`.
- `metrics/catalogue.yaml` (task 08.02) is the machine-checked source from 08.02 on: every `flowforge_*` metric's name, type, labels and owning services (`api`, `scheduler`, `worker`, `raft`, `processor`, `producer`, `aiops`, the Prometheus job names), the labels never allowed (`run_id`, `task_id`, `attempt_id`, `event_id`, `worker_id`, `investigation_id`, `approval_id`, `user`, `key`, `message`, `error`, `query`, `path`, `url`), a cap on each label's distinct values per scrape (64; `symbol` 51), the exporter metrics dashboards may use, and `seen_when` for vectors exported only once observed. `make test-metrics` scrapes every service after a workload and fails on a missing, undeclared, mistyped or mislabelled metric; the dashboard tests fail on a dashboard or recording rule naming an unknown metric. A new metric is added here and to the catalogue in the same change.

Logs: JSON, fields `ts, level, msg, service, version, request_id, run_id, task_id, attempt_id, worker_id, trace_id, span_id, err`. From 08.03 the contract is `schemas/logs/log-line.schema.json`: `ts`, `level`, `msg`, `service` required; a request line (with `method`) has a `request_id` or `trace_id`; `trace_id` and `span_id` together; `err` a string when present (a nil error adds no field). The AI service's lines follow it too (uvicorn's and libraries' lines included). `make log-audit` checks every process's log against it, and that no seeded secret appears. Spans: `http.<route>`, `scheduler.tick`, `worker.execute`, `kafka.publish`, `kafka.consume`, `processor.batch`, `ai.investigation`, `ai.tool.<name>`.

Tracing (task 08.01; `docs/architecture/tracing.md`): W3C `traceparent` on every hop. A run's trace starts at the request that created it and is stored in `workflow_runs.trace_context`; the worker continues it from the lease (`Task.traceparent`), the AI service from the HTTP header, the relay from the event envelope's `trace` (also the Kafka header), the processor from the tick records' header. Added span names: `db.<sqlc query name>` (queries inside a trace only), `worker.v1.WorkerService/<Method>` (gRPC; `PollTask`, `Heartbeat`, `Register`, `Deregister` are not traced), `ai.node.<name>`. `scheduler.tick` is not in any run's trace: it links to the trace of each run it processed, and only a pass that found runs makes one. `kafka.consume` is not emitted: the processor's `processor.batch` (one per batch, parented on its first traced record, linked to the others, never one per tick) covers consumption, and the other consumers are CLIs. Span attributes are ids, enums, route patterns and counts only: no payloads, results, prompts, log text, keys or prices; error messages are cut to 200 characters. Service names: `flowforge-api`, `flowforge-scheduler`, `flowforge-worker`, `flowforge-processor`, `aiops`.

## 12. Market data DDL (database `marketdata`, migrations `migrations/marketdata/`)

The migrations are the source of truth (task 05.02; 00A amendment "ADR-011 amendment — 05.02"). Prices, sizes and derived prices are `numeric`, never floating point; only statistics of log returns are `double precision`.

```sql
CREATE TABLE market_ticks (                         -- 0001; hypertable on event_time, 1-day chunks
  event_time timestamptz NOT NULL, symbol text NOT NULL CHECK (symbol ~ '^[A-Z]{1,6}(\.[A-Z])?$'),
  event_id text NOT NULL, price numeric NOT NULL CHECK (price > 0), size numeric NOT NULL CHECK (size >= 0),
  source text NOT NULL, sequence bigint, ingested_at timestamptz NOT NULL, kafka_partition integer,
  kafka_offset bigint, late boolean NOT NULL DEFAULT false,
  PRIMARY KEY (event_id, event_time)               -- hypertable requires partition col in unique keys
);
CREATE INDEX ix_ticks_symbol_time ON market_ticks (symbol, event_time DESC);
-- Dedupe: INSERT … ON CONFLICT (event_id, event_time) DO NOTHING; RowsAffected()==0 counts a duplicate.
-- The same event_id with a different event_time is a distinct row (a producer bug 05.09 reports).

CREATE TABLE market_aggregates (                    -- 0002; hypertable on window_start, 7-day chunks
  symbol text NOT NULL, window_size text NOT NULL CHECK (window_size IN ('1m','5m')),
  window_start timestamptz NOT NULL, open numeric NOT NULL, high numeric NOT NULL, low numeric NOT NULL,
  close numeric NOT NULL, volume numeric NOT NULL CHECK (volume >= 0), vwap numeric NOT NULL,
  event_count integer NOT NULL CHECK (event_count > 0), moving_avg numeric, volatility double precision,
  anomaly boolean NOT NULL DEFAULT false, status text NOT NULL DEFAULT 'open' CHECK (status IN ('open','final')),
  version bigint NOT NULL DEFAULT 1, input_hash text NOT NULL, last_updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (symbol, window_size, window_start)
);

-- Empty windows are never upserted (event_count > 0); domain.Aggregate returns Count 0 for them.

CREATE TABLE market_ingest_state (                  -- 0003; per consumer group and partition, informational
  consumer_group text NOT NULL, topic text NOT NULL, partition integer NOT NULL CHECK (partition >= 0),
  last_offset bigint NOT NULL CHECK (last_offset >= 0), max_event_time timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, topic, partition)
);
CREATE TABLE market_replay_jobs (                   -- 0003; bounded replays (05.07); id = idempotency key
  id text PRIMARY KEY, mode text NOT NULL CHECK (mode IN ('offset','timestamp','time_range')),
  spec jsonb NOT NULL,
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','running','succeeded','failed','cancelled')),
  progress jsonb NOT NULL DEFAULT '{}',
  events_read bigint NOT NULL DEFAULT 0 CHECK (events_read >= 0),
  events_written bigint NOT NULL DEFAULT 0 CHECK (events_written >= 0),
  error text, created_at timestamptz NOT NULL DEFAULT now(), started_at timestamptz,
  finished_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_replay_jobs_active ON market_replay_jobs (created_at) WHERE status IN ('pending','running');
-- market_replay_jobs (05.07): spec = replay.Spec JSON; progress = {"partitions":{"<p>":{"start","end","next"}},
-- "inserted","dlq_suppressed"}; replays read as group flowforge-replay-<id> and commit no Kafka offsets.
-- 0004: market_ticks compression after 2 days (segment by symbol) and retention of 14 days.
-- 0005: market_ticks.raw jsonb (nullable; FF_STREAM_KEEP_RAW, 05.04).
CREATE SEQUENCE market_dirty_generation;            -- 0006 (05.05)
CREATE TABLE market_dirty_windows (                 -- 0006; the aggregator's durable dirty set
  symbol text NOT NULL, window_size text NOT NULL CHECK (window_size IN ('1m','5m')),
  window_start timestamptz NOT NULL,
  generation bigint NOT NULL DEFAULT nextval('market_dirty_generation'), -- re-marking gives a new one
  PRIMARY KEY (symbol, window_size, window_start)
);
CREATE INDEX ix_dirty_windows_generation ON market_dirty_windows (generation);
CREATE INDEX ix_aggregates_open ON market_aggregates (window_start) WHERE status = 'open';
-- market_aggregates (05.05): status is 'final' once the symbol's latest stored tick minus the allowed
-- lateness reaches the window end; a row is written only when a computed column changes (then version + 1).
CREATE TABLE market_tick_batches (                  -- 0007 (05.10); GENERATE_TICKS idempotency by batch_id
  batch_id text PRIMARY KEY, spec jsonb NOT NULL,   -- spec: the first attempt's resolved GenerateSpec
  status text NOT NULL DEFAULT 'publishing' CHECK (status IN ('publishing','published')),
  summary jsonb, created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz
);
```
Formulas (`internal/stream/domain`, worked examples in `docs/architecture/market-data-math.md`):

- **VWAP** = Σ(price·size)/Σsize, rounded to 8 places; the close when Σsize = 0.
- **Moving average** = mean of the last 5 closes of the same window size (8 places).
- **Volatility** = sample std-dev (divisor m − 1) of the m = n − 1 log returns of the last n = 20 closes; null below 3 closes.
- **Anomaly** = |z| > k with z = (close − mean)/s over the previous n closes: defaults n = 20, k = 3, at least 10 samples (never flagged below).
- **Lateness** (FR-KAFKA-09): watermark = max(event_time) − 30 s. A window ending after it is on time; one that ended at most 10 min (`FF_STREAM_MAX_LATENESS`, 05.04) before it is recomputed. Older: not stored, DLQ reason `too_late`.

## 13. AI database (`aiops`)
`kb_documents(doc_id pk, title, source_path, version, content_hash, scope, tags text[], updated_at)`, `kb_chunks(chunk_id pk, doc_id fk, section, chunk_idx, content, embedding vector(<dim>), metadata jsonb)` with HNSW index; `investigations(id pk, request jsonb, status, result jsonb, evidence jsonb, created_at, completed_at)`; added by 06.01: `investigation_steps(investigation_id fk, step_idx, node, detail jsonb, started_at, finished_at; pk (investigation_id, step_idx))`, `eval_runs(id pk, mode, metrics jsonb, passed, started_at, finished_at)`; migrations are Alembic revisions in `services/aiops/migrations` (0001 = all of the above); added by 06.03 (revision 0002): `kb_documents.doc_type` (`runbook`, `architecture`, `reference`), `kb_chunks.content_hash` (SHA-256 of the embedded text: title, section, chunk) and `kb_chunks.tsv` (generated `tsvector`, title weight A, section B, text D, GIN index), `kb_chunks.metadata` = `{title, section, chunk_index}`, `kb_chunks.chunk_id` = `<doc_id>#<chunk_idx>`, `kb_ingest_runs(id pk, source, status completed|failed, docs_seen, docs_written, docs_deleted, chunks_inserted, chunks_updated, chunks_unchanged, chunks_deleted, error, started_at, finished_at)`; embedding dimension is config (`AI_EMBED_DIM`, default 384 for the deterministic local embedder). Used by 06.05 (no migration): `investigations.evidence` = the result's `evidence[]`; one `investigation_steps` row per node execution, `step_idx` in order, `detail` = `{inputs_hash, tool_calls[{tool, args, ok, error, refs}], duration_ms, retries}`; a restarted investigation's steps are deleted and recorded again.
