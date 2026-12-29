# Configuration

Go services read their configuration through `internal/config` (task 01.03). Each service's `main` calls `config.Load` once and passes the parts each constructor needs; there is no global config. The variable names and defaults come from `00E` §6 ([contracts reference](../implementation/00E_CONTRACTS_REFERENCE.md)); `internal/config/drift_test.go` fails if a variable a service reads is missing from this page, `.env.example` or `00E` §6.

```go
cfg, err := config.Load[config.API](config.Options{Prefix: "FF"})
if err != nil {
	return err // a *config.ValidationError lists every invalid variable
}
logger.Info("config", "values", cfg.Redacted())
```

## Precedence

Later layers win:

1. The default in the struct tag (the table below).
2. The YAML file named by `FF_CONFIG_FILE`, if set.
3. Environment variables. A variable that is set but empty counts as unset, so it can't clear a file value by accident.

The config file is a flat map of the same variable names to scalar values. Lists stay comma-separated, as in the environment:

```yaml
FF_ENV: dev
FF_SCHED_TICK: 250ms
FF_KAFKA_BROKERS: localhost:9092,localhost:9093
```

A key that no FlowForge service reads, such as a typo like `FF_PG_DNS`, is rejected. Keys that belong to another service are allowed, so one file can serve every service. An unreadable or malformed file fails `Load` with a plain error.

## Validation

`Load` checks every variable and reports all problems at once in a `*config.ValidationError` (`Fields []FieldError`, each with `Env` and `Msg`). Messages never include the value, so the error is safe to log even for secrets.

| Rule | Meaning |
|---|---|
| `required` | Must be set (no default exists) |
| `required_in_prod` | Must be set when `FF_ENV=prod` |
| `positive` | Number or duration greater than 0 |
| `dsn` | URL-form Postgres DSN: `postgres://` or `postgresql://`, with a host and database name |
| `addr` | `host:port`; the host may be empty (`:8080`); applies to each item of a list |
| `url` | Absolute URL with a scheme and host |
| `oneof` | One of the listed values |
| `queue_limits` | Each item is `queue=n` with a non-empty queue and an integer n > 0 |

Cross-field rules: `FF_LEADER_RENEW` must be less than half of `FF_LEADER_TTL`, and `FF_WORKER_HEARTBEAT` less than half of `FF_WORKER_LEASE_TTL`, so a lease survives one missed renewal. With `FF_COORDINATION=raft`, `FF_WORKER_LEASE_TTL` must be at least `3s`, three times the Raft election timeout, so a Raft leader change never expires the leases of workers that keep heartbeating. Durations use Go syntax (`500ms`, `10s`, `1m30s`).

## Variables

Defaults are dev-only. "—" means there is no default.

| Variable | Default | Rules | Read by (struct) |
|---|---|---|---|
| `FF_ENV` | `dev` | oneof `dev test prod` | all (`Common`) |
| `FF_LOG_LEVEL` | `info` | oneof `debug info warn error` | all (`Common`) |
| `FF_LOG_FORMAT` | `json` | oneof `json text` | all (`Common`) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4317` | url | all (`Common`) |
| `FF_OTEL_SAMPLER` | — (`1`, or `0.1` when `FF_ENV=prod`) | ratio: 0 to 1; the share of new traces kept, parent-based (08.01) | all (`Common`) |
| `FF_PPROF_ENABLED` | `false` | `true` or `false`; serves `net/http/pprof` under `/debug/pprof/` on the service's HTTP listener for profiling (09.03). Unauthenticated, so refused when `FF_ENV=prod` | all (`Common`) |
| `FF_CONFIG_FILE` | — | file path | `Load` itself (`<Prefix>_CONFIG_FILE`) |
| `FF_PG_DSN` | `postgres://flowforge:flowforge@localhost:5432/flowforge?sslmode=disable` | dsn, secret | `API`, `Scheduler`, `Migrate` |
| `FF_MD_PG_DSN` | `postgres://md:md@localhost:5433/marketdata?sslmode=disable` | dsn, secret | `Processor`, `API` (analytics), `Worker` (market-data tasks; unset disables them), `Migrate` |
| `FF_API_HTTP_ADDR` | `:8080` | addr | `API` |
| `FF_API_GRPC_ADDR` | `:9090` | addr | `API` |
| `FF_API_SHUTDOWN_DELAY` | `0s` | duration; after SIGTERM, `/readyz` answers 503 this long while requests are still served, so a load balancer stops routing before the listener closes (set it to the balancer's probe interval, e.g. `5s`); `0s` closes at once | `API` |
| `FF_ADMIN_BOOTSTRAP_KEY` | — | required_in_prod, secret | `API` |
| `FF_AUTH_DISABLED` | `false` | oneof `true false`; `true` rejected when `FF_ENV=prod` | `API` |
| `FF_CANCEL_GRACE` | `30s` | positive; how long workers get to stop a cancelled run's RUNNING attempts before they are force-cancelled ([run control](architecture/run-control.md)) | `API` |
| `FF_API_RATE_LIMIT_RPS` | `50` | positive; per API key, burst 2×, `worker` keys 4× | `API` |
| `FF_AI_READ_RATE_LIMIT_RPS` | `30` | positive; per `ai-readonly` key on `/internal/v1`, burst 2× ([internal read API](api/internal-read-api.md)) | `API` |
| `FF_AI_READ_REDACT_PATTERNS` | — | whitespace-separated RE2 patterns the internal read API masks, on top of the built-in ones; an invalid pattern fails startup | `API` |
| `FF_AI_BOOTSTRAP_KEY` | — | secret; dev/test only (refused when `FF_ENV=prod`): stored at startup as the `ai-readonly` key `aiops`, so the demo's AI service has a known key | `API` |
| `FF_SSE_MAX_CONNECTIONS` | `200` | positive; open event streams beyond this get 503 ([events](architecture/events.md)) | `API` |
| `FF_PROCESSOR_STATS_URL` | `http://localhost:8085/stats` | url; the processor's counters for `GET /api/v1/marketdata/pipeline` ([market data API](api/marketdata.md)) | `API` |
| `FF_PROCESSOR_READY_URL` | `http://localhost:8085/readyz` | url; what the `ENSURE_PROCESSOR` task probes ([market-data workflow](architecture/marketdata-workflow.md)) | `Worker` |
| `FF_RAFT_ENDPOINTS` | `raft-1:7000,raft-2:7000,raft-3:7000` | addr (each) | `API`, `Scheduler` |
| `FF_COORDINATION` | `local` | one of `local`, `raft` (leader election and worker leases; 04.07) | `API`, `Scheduler` |
| `FF_SCHED_HTTP_ADDR` | `:8081` | addr; serves `/metrics`, `/healthz`, `/readyz` | `Scheduler` |
| `FF_SCHED_TICK` | `500ms` | positive | `Scheduler` |
| `FF_QUEUE_LIMITS` | — (unlimited) | queue_limits: `queue=n` items, n > 0; caps QUEUED+RUNNING tasks per queue across runs | `Scheduler` |
| `FF_EVENT_PUBLISHER` | `log` | oneof `log kafka none`; the outbox relay's publisher (`kafka`: task 05.08, with the `FF_KAFKA_*` settings) ([events](architecture/events.md), [publishing](architecture/event-publishing.md)) | `Scheduler` |
| `FF_OUTBOX_MAX_ATTEMPTS` | `10` | positive; how many permanent failures (invalid, too large) move a row to `flowforge.dlq` and mark it dead; transient failures retry indefinitely ([publishing](architecture/event-publishing.md)) | `Scheduler` |
| `FF_RETENTION_OUTBOX` | `72h` | positive; published outbox rows are deleted after this | `Scheduler` |
| `FF_RETENTION_EVENTS` | `720h` | positive; workflow events (run history) are deleted after this | `Scheduler` |
| `FF_RETENTION_TASK_LOGS` | `336h` | positive; task log lines are deleted after this | `Scheduler` |
| `FF_RETENTION_IDEMPOTENCY` | `24h` | positive; a run's `Idempotency-Key` is cleared after this | `Scheduler` |
| `FF_CRON_MISSED_GRACE` | `60s` | positive; how late a cron fire may still start its run; later fires follow the trigger's `missed_policy` ([cron](architecture/cron.md)) | `Scheduler` |
| `FF_LEADER_TTL` | `10s` | positive | `Scheduler` |
| `FF_SCHED_NODE_ID` | unset (the hostname) | this scheduler's name among leader candidates (raft mode; 04.07) | `Scheduler` |
| `FF_LEADER_RENEW` | `3s` | positive, < TTL/2 | `Scheduler` |
| `FF_KAFKA_BROKERS` | `localhost:9092` | required, addr (each); the Compose broker is `localhost:19092` from the host, `kafka:9092` inside Compose | `Scheduler` (outbox relay), `Worker`, `Processor`, `Kafka` (`flowforgectl topics`, `internal/kafka`) |
| `FF_KAFKA_CLIENT_ID` | `flowforge` | the client id the broker logs and quotas see; each service sets its own name | `Kafka` |
| `FF_KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | oneof `PLAINTEXT SSL SASL_PLAINTEXT SASL_SSL` (09.01) | `Kafka` |
| `FF_KAFKA_TLS_CA` | — (system roots) | path; the CA for `SSL` and `SASL_SSL` | `Kafka` |
| `FF_KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | oneof `PLAIN SCRAM-SHA-256 SCRAM-SHA-512`; for `SASL_*` | `Kafka` |
| `FF_KAFKA_SASL_USERNAME` | — | required with `SASL_*` | `Kafka` |
| `FF_KAFKA_SASL_PASSWORD` | — | secret; required with `SASL_*` | `Kafka` |
| `FF_PRODUCER_RATE` | `100` | positive; ticks per second; `--rate` overrides ([generator](architecture/market-data-generator.md)) | `Producer` |
| `FF_PRODUCER_HTTP_ADDR` | `:8084` | addr; `/metrics`, `/healthz`, `/readyz` | `Producer` |
| `FF_PROCESSOR_HTTP_ADDR` | `:8085` | addr; `/metrics`, `/healthz`, `/readyz` ([stream processor](architecture/stream-processor.md)) | `Processor` |
| `FF_STREAM_GROUP` | `flowforge-processor` | required; the live consumer group (the API reports its lag; `WAIT_FOR_CATCHUP` waits on it) | `Processor`, `API`, `Worker` |
| `FF_STREAM_BATCH_SIZE` | `500` | positive; records per batch | `Processor` |
| `FF_STREAM_BATCH_MAX_WAIT` | `200ms` | positive; the longest wait for a batch | `Processor` |
| `FF_STREAM_ALLOWED_LATENESS` | `30s` | positive; the watermark trails the latest event time by this | `Processor` |
| `FF_STREAM_MAX_LATENESS` | `10m` | positive; how long a closed window takes late ticks before they go to the DLQ as `too_late` | `Processor` |
| `FF_STREAM_PROVISIONAL_INTERVAL` | `5s` | positive; how often the aggregator recomputes dirty windows ([stream aggregation](architecture/stream-aggregation.md)) | `Processor` |
| `FF_STREAM_DIRTY_MAX` | `100000` | positive; dirty windows at which the processor's batches wait (backpressure) | `Processor` |
| `FF_STREAM_QUEUE_DEPTH` | `4` | positive; batches each stage worker's queue holds; fetch pauses at 3/4 of the total, resumes at 1/4 ([backpressure](architecture/stream-backpressure.md)) | `Processor` |
| `FF_STREAM_DECODE_WORKERS` | `2` | positive; decode workers (a partition always goes to the same one) ([backpressure](architecture/stream-backpressure.md)). Near 5,000 events/s set this and `FF_STREAM_PERSIST_WORKERS` to the partition count, so no partition shares a worker ([L5a](testing/performance-report.md)) | `Processor` |
| `FF_STREAM_PERSIST_WORKERS` | `4` | positive; persist workers: the bound on concurrent TimescaleDB writes ([backpressure](architecture/stream-backpressure.md)) | `Processor` |
| `FF_STREAM_COMMIT_INTERVAL` | `1s` | positive; offsets are committed at most this often (and on revoke and shutdown) ([backpressure](architecture/stream-backpressure.md)) | `Processor` |
| `FF_SHUTDOWN_TIMEOUT` | `30s` | positive; the drain's bound on SIGTERM and on a partition revoke ([backpressure](architecture/stream-backpressure.md)) | `Processor` |
| `FF_STREAM_SESSION_TIMEOUT` | `45s` | positive; Kafka group session timeout: how long a dead processor keeps its partitions (broker minimum 6s) ([backpressure](architecture/stream-backpressure.md)) | `Processor` |
| `FF_STREAM_KEEP_RAW` | `false` | oneof `true false`; store each record's value in `market_ticks.raw` (debugging) | `Processor` |
| `FF_REPLAY_MAX_EVENTS_PER_SEC` | `5000` | positive; records a replay reads (and so writes) per second; replays reuse the `Processor` stream settings ([replay runbook](runbooks/market-data-replay.md)) | `Replay` |
| `FF_WORKER_LEASE_TTL` | `15s` | positive | `API`, `Worker`, `Scheduler` (recovery) |
| `FF_WORKER_HEARTBEAT` | `5s` | positive, < lease TTL/2 | `API`, `Worker`, `Scheduler` (recovery) |
| `FF_WORKER_ID` | — | required | `Worker` |
| `FF_WORKER_QUEUES` | — | required (list) | `Worker` |
| `FF_WORKER_CAPACITY` | — | positive | `Worker` |
| `FF_API_GRPC_TARGET` | — | required, addr | `Worker` |
| `FF_WORKER_TOKEN` | — | secret | `Worker` |
| `FF_WORKER_HTTP_ADDR` | `:8082` | addr; serves `/metrics`, `/healthz`, `/readyz` | `Worker` |
| `FF_WORKER_SHUTDOWN_GRACE` | `30s` | positive; running attempts may finish this long after SIGTERM | `Worker` |
| `FF_WORKER_SHUTDOWN_POLICY` | `drain` | `drain` or `abandon`; on SIGTERM, `drain` lets running attempts finish within the grace, `abandon` hands them back at once (reported `WORKER_SHUTDOWN`, retryable, so another worker retries them) | `Worker` |
| `FF_WORKER_ENABLE_CRASH_HANDLER` | `false` | oneof `true false`; `true` rejected when `FF_ENV=prod` | `Worker` |
| `FF_AI_URL` | `http://ai-ops:8000` | url | `Worker`, `API` (the operator proxy, 07.03) |
| `FF_AI_TOKEN` | — | secret | `Worker` (the `AI_INVESTIGATION` task, 06.06; unset disables it), `API` (`POST /api/v1/investigations`, 07.03; unset answers 503) |
| `FF_RAFT_NODE_ID` | — | positive (uint64, as the etcd Raft library requires) | `Raft` |
| `FF_RAFT_PEERS` | — | required (list of `<id>=<host:port>`, e.g. `1=raft-1:7001,2=raft-2:7001,3=raft-3:7001`; parsed by `node.ParsePeers`, 04.02) | `Raft` |
| `FF_RAFT_DATA_DIR` | — | required | `Raft` |
| `FF_RAFT_CLIENT_ADDR` | — | required, addr | `Raft` |
| `FF_RAFT_PEER_ADDR` | — | required, addr | `Raft` |
| `FF_RAFT_PROPOSAL_TIMEOUT` | `3s` | positive (how long a write waits for its entry to apply, within the client's deadline; 04.04) | `Raft` |
| `FF_RAFT_HTTP_ADDR` | `:8083` | addr (`/metrics`, `/healthz`, `/readyz`; 04.04) | `Raft` |
| `FF_RAFT_SNAPSHOT_ENTRIES` | `10000` | ≥ 50 (snapshot every this many applied entries; 04.06) | `Raft` |
| `FF_RAFT_SNAPSHOT_TRAILING` | `1000` | positive, below `FF_RAFT_SNAPSHOT_ENTRIES` (log entries kept before a snapshot; 04.06) | `Raft` |
| `FF_RAFT_ADMIN_TOKEN` | empty | secret; authorises the `Admin` gRPC service and the `flowforge-raft` admin subcommands; empty disables them (dev/ops; 04.06) | `Raft` |
| `FF_TLS_CERT` | — (plain text) | path to this service's PEM certificate; with `FF_TLS_KEY` and `FF_TLS_CA`; served on its listeners and presented to the services it calls ([hardening](security/hardening.md)) | `API`, `Raft`, `Scheduler`, `Worker` |
| `FF_TLS_KEY` | — | path to its PEM key; set with `FF_TLS_CERT` | `API`, `Raft`, `Scheduler`, `Worker` |
| `FF_TLS_CA` | — | path to the CA that verifies client certificates and the servers this service calls | `API`, `Raft`, `Scheduler`, `Worker` |
| `FF_TLS_CLIENT_AUTH` | `none` | oneof `none require`; `require` (needs `FF_TLS_CA` and a certificate): the Raft ports and the API's worker gRPC refuse clients without a certificate from `FF_TLS_CA`. The REST API never asks for one | `API`, `Raft` |
| `FF_ALLOW_PLAINTEXT` | `false` | `true` lifts the `FF_ENV=prod` transport rules (TLS, `FF_TLS_CLIENT_AUTH=require`, `sslmode`); the dev keys and dev DSNs stay refused | `API`, `Raft`, `Scheduler`, `Worker` |

Not read through `internal/config`:

- `FF_DEV_PG_PORT`, `FF_DEV_MD_PORT`: Compose host ports ([development guide](development.md)).
- `FF_DEV_JAEGER_PORT`: Jaeger's host port (default `16686`, Compose profile `observability`; [tracing](architecture/tracing.md)).
- `FF_DEV_PROMETHEUS_PORT`, `FF_DEV_GRAFANA_PORT`, `FF_DEV_GRAFANA_PASSWORD`: Prometheus's and Grafana's host ports (defaults `9090`, `3000`) and Grafana's admin password (default `admin`; dev only), Compose profile `observability` ([observability](architecture/observability.md)).
- `FF_DEV_ALERTMANAGER_PORT`: Alertmanager's host port (default `9093`), Compose profile `observability`; its notifications go to the `alert-sink` container's log ([alerting](architecture/alerting.md)).
- `FF_DEV_AI_OTLP_ENDPOINT`: where the AI service in Compose sends spans (unset: none; `make trace-up` sets `http://jaeger:4318`).
- `FF_DEV_WEB_PORT`: the dashboard's host port (default `8088`), Compose profile `ui` ([quickstart](guides/quickstart.md)).
- `FF_VERSION`, `FF_COMMIT`: the version and commit Compose stamps into the images it builds (defaults `dev`, `unknown`; `make stack-up` and `make demo` pass `git describe` and the short commit).
- `FF_HEALTH_URL`: read by `flowforge-healthcheck`, the Go images' `HEALTHCHECK` (09.02): each image sets it to its service's `/readyz`; an `https://` URL is verified against `FF_TLS_CA` (the secure override sets the API's).
- `FF_WEB_RESOLVER`: the DNS server the dashboard image's nginx resolves `FF_WEB_API_UPSTREAM` with (default `127.0.0.11`, Docker's embedded DNS), so it starts before the API does.
- `FF_DEMO_SKIP_UP`, `FF_CLONE_URL`, `FF_CLONE_REF`: tooling only: `scripts/demo/demo.sh` on the stack already up (`1`), and what `scripts/ci/fresh-clone-check.sh` clones (default this checkout at `HEAD`).
- `FF_TEST_PG_DSN`, `FF_TEST_MD_DSN`, `FF_TEST_REQUIRE_DOCKER`: read by `internal/testutil`, the one package besides `internal/config` and `cmd/**` that the lint rule lets read the environment (`00A` amendment of 01.02).
- `FF_FAILPOINTS`: read by `internal/testutil/failpoint` in test builds with the tag `failpoint` only; `name=error|panic` items arm crash-consistency failpoints ([recovery](architecture/recovery.md)). Production builds ignore it.
- `AI_*`, `FF_AI_SERVICE_KEY`: the Python AI service's own settings, read by `aiops.core.config.Settings` ([below](#ai-service)).
- `FF_WEB_API_URL`, `FF_WEB_API_UPSTREAM`, `FF_WEB_E2E_KEY`, `FF_WEB_E2E_BASE_URL`: the dashboard's tooling (07.01): the API the Vite dev server proxies to, the API the `Dockerfile.web` nginx proxies to, and the Playwright smoke flow's key and target ([web dashboard](architecture/web-ui.md)).
- `FF_WEB_E2E_COMPOSE`, `FF_WEB_E2E_SCREENSHOTS`, `FF_WEB_E2E_MD_PAUSE`, `FF_WEB_E2E_MD_RESUME`: the 07.02 Playwright specs, tooling only. The Compose command the cluster chaos tests kill and restart `scheduler-N` and `worker-N` with (unset: those tests skip); a folder to save the dashboard guide's screenshots in; and the shell commands that pause and resume a market-data processor (unset: `marketdata.spec` skips, as in Compose, which runs no processor).
- `FF_E2E_UI`, `FF_WEB_E2E_AI_DEFINITION`: the 07.03 dashboard gate, tooling only. `make test-e2e-ui` sets `FF_E2E_UI=1` (and `FF_E2E_AI_SERVICE=1`) to run `TestUIIncidentLoop`, which starts FlowForge, the market-data pipeline with its processor paused and the AI service in mock mode, then runs `web/e2e/incident-loop.spec.ts` with the `market-data-demo` definition id in `FF_WEB_E2E_AI_DEFINITION` and a `kill -CONT` command in `FF_WEB_E2E_MD_RESUME`. Unset, both skip.
- `FF_BENCH_WARMUP`, `FF_BENCH_DURATION`, `FF_BENCH_REPS`, `FF_BENCH_TRIALS`, `FF_BENCH_EVENTS`, `FF_BENCH_OUT`, `FF_BENCH_COMMIT`, `FF_BENCH_PROFILE`, `FF_BENCH_REPORT`: the 09.03 load scenarios, tooling only, read by `test/load` and `scripts/bench/run-all.sh`. Defaults are the methodology's (60 s warm-up, 5 min window, 3 reps, 20 failover trials, a 1,000,000-event replay, results in `docs/testing/results`); `make bench-smoke` shortens them all. `FF_BENCH_PROFILE` names a directory for CPU and heap profiles and turns on `FF_PPROF_ENABLED` in the services it starts. See [benchmark-methodology.md](testing/benchmark-methodology.md).
- `FF_RESTORE_RESTART`, `FF_BACKUP_CHECK_DIR`: the 09.05 backup scripts, tooling only: `0` makes `scripts/ops/restore.sh` leave the services it stopped stopped (default: restart them), and the work directory of `make backup-restore-check` (default `tmp/backup-check`) ([operations](operations.md#backup-and-restore)).
- `FF_K8S_VERSION`, `FF_K8S_CLUSTER`, `FF_K8S_NODE_IMAGE`, `FF_K8S_KEEP`, `FF_K8S_SKIP_BUILD`, `FF_K8S_PORT`: the 09.06 Kubernetes checks, tooling only: the schema version `make k8s-validate` checks against (default `1.37.0`), and for `deploy/k8s/kind.sh` the kind cluster's name (`flowforge`), its node image (kind v0.33.0's own), `1` to keep the cluster after `make k8s-smoke`, `1` to load the images already built, and the local port of the API's port-forward (`18080`). [Kubernetes guide](guides/kubernetes.md).

## AI service

`services/aiops` reads its settings with `Settings.load(os.environ)` (pydantic-settings, no `.env` file), and any invalid value stops startup with one `ConfigError` naming each variable. The startup log prints `Settings.redacted()`, where secrets show as `***` ([AI service](architecture/ai-service.md)).

| Variable | Default | Validation | Notes |
|---|---|---|---|
| `AI_MODE` | `mock` | `mock` or `live` | `mock` needs `AI_LLM_PROVIDER=mock` and `AI_EMBED_PROVIDER=hash`, and never imports an SDK. |
| `AI_LLM_PROVIDER` | `mock` | `mock`, `anthropic` or `openai_compat` | `anthropic` reads the SDK's own `ANTHROPIC_API_KEY`. |
| `AI_EMBED_PROVIDER` | `hash` | `hash` or `openai` | `openai` needs `AI_OPENAI_BASE_URL` and `AI_EMBED_MODEL`. |
| `AI_EMBED_DIM` | `384` | positive | Must equal the `kb_chunks.embedding` column's dimension: with `AI_DB_URL` set, startup compares them and stops on a mismatch. Changing it needs a new migration and a reindex. |
| `AI_LLM_MODEL` | `claude-opus-5-5` | — | Live mode only. |
| `AI_EMBED_MODEL` | — | — | Live `openai` embeddings only. |
| `AI_OPENAI_BASE_URL` | — | url | Needed by `openai_compat` and `openai`. |
| `AI_OPENAI_API_KEY` | — | secret | Bearer key for the OpenAI-compatible endpoints. |
| `AI_DB_URL` | — | secret (DSN) | The `aiops` database; also read by `alembic` (`make ai-migrate`). Unset: investigations are kept in memory (development only). |
| `AI_FLOWFORGE_URL` | `http://flowforge-api:8080` | url | FlowForge's internal read API (06.02). |
| `AI_FLOWFORGE_TOKEN` | — | secret | The `ai-readonly` key the tools use (06.04). |
| `AI_FLOWFORGE_CA` | — | readable file | The CA that signed FlowForge's certificate, for an `https` `AI_FLOWFORGE_URL` (09.01). Unset: the system roots. |
| `AI_PROM_URL` | — | url | Prometheus, for the metric tools (06.04). |
| `AI_KB_PATH` | — | path | The knowledge-base corpus directory (`kb/`) that `POST /ai/v1/knowledge/ingest` reads ([AI knowledge base](architecture/ai-kb.md)). Unset: only inline documents can be ingested. Compose mounts the repository's `kb/`, `docs/` and `implementation/` read-only and sets it. |
| `FF_AI_SERVICE_KEY` | — | secret | The bearer key callers present (the worker's `FF_AI_TOKEN`). Unset: every authenticated route answers 401. |
| `AI_MAX_TOKENS` | `4096` | positive | Per model call. |
| `AI_MAX_TOOL_CALLS` | `12` | positive | Tool calls per investigation (FR-AI-05; task 06.04's budget, `Budget.from_settings`). |
| `AI_TIMEOUT_S` | `60` | positive | Per provider call. |
| `AI_LOG_LEVEL` | `info` | `debug`, `info`, `warning` or `error` | |

## Secrets

Fields of type `config.Secret` (DSNs, keys, tokens) print as `***` in every `fmt` verb, `encoding/json`, `encoding.TextMarshaler` and `slog`. Only `Reveal()` returns the value, so use it only where the value is consumed. Secret fields must be exported: `fmt` prints unexported fields without calling their methods. `Redacted()` on each service struct returns every variable for the startup log, with set secrets shown as `***` and unset ones as an empty string.

Secrets come only from the environment, the config file, or a file named by `X_FILE` (`00C` §10.4). For any secret variable `X`, `X_FILE` names a file holding it (a Docker or Kubernetes secret); a trailing newline is trimmed, setting both `X` and `X_FILE` is an error, and an unreadable file is an error naming `X_FILE`, never its content. The AI service does the same for its secret `AI_*` variables and `FF_AI_SERVICE_KEY`.

With `FF_ENV=prod` the services refuse to start with dev defaults (task 09.01): the published dev admin and AI keys, the built-in dev DSNs, a DSN without `sslmode=require`, `verify-ca` or `verify-full`, listeners without TLS and `FF_TLS_CLIENT_AUTH=require`, a worker without `FF_WORKER_TOKEN`. Each refusal names its variable. `FF_ALLOW_PLAINTEXT=true` lifts only the transport rules. The full list is in [hardening](security/hardening.md).

## Reading the environment elsewhere

The `forbidigo` lint rule rejects `os.Getenv`, `os.LookupEnv` and `os.Environ` everywhere except `internal/config`, `cmd/**` and `internal/testutil`. Add a field to a service struct instead, and add the variable to `00E` §6, `.env.example` and this page in the same change.
