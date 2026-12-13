# Development

How to set up a machine to build, run and test FlowForge. Exact versions live in [`decisions/versions.md`](decisions/versions.md).

## Prerequisites

| Tool | Needed from | Version | Install (macOS) |
|---|---|---|---|
| Go | 01.01 | as in `go.mod` | `brew install go` |
| golangci-lint | 01.01 | as in `docs/decisions/versions.md` | `brew install golangci-lint` |
| Docker with Compose v2 | 01.02 | recent Docker Desktop or Engine | Docker Desktop |
| sqlc | 02.01 | 1.31.1 (`SQLC_VERSION` in the Makefile) | `go install github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1` |
| buf | 03.01 / 04.01 | recorded by 03.01 | `brew install bufbuild/buf/buf` |
| Python | 06.01 | ≥ 3.12 | `brew install python` |
| Node.js | 07.01 | ≥ 20 | `brew install node` |
| actionlint, shellcheck | optional | any recent | `brew install actionlint shellcheck` |

## Commands

```bash
make help              # list targets
make lint test         # what CI runs first (lint includes integration-tagged files)
make test-race         # unit tests with the race detector
make test-integration  # integration tests against real databases (10-minute timeout)
make test-e2e          # real binaries as subprocesses + the chaos soak (docs/testing/e2e.md)
make test-e2e-ai       # the AI full loop with the real AI service in mock mode (needs uv; docs/testing/ai-evaluation.md)
make ai-eval           # the AI evaluation gate; make ai-eval-baseline rewrites the baseline and docs/testing/ai-eval-report.md
make test-fault-raft   # the Raft fault suite, 5 runs, renders docs/testing/raft-fault-report.md (docs/testing/fault-injection.md)
make test-fault-streaming  # the streaming fault suite, 3 runs, renders docs/testing/streaming-fault-report.md (docs/testing/fault-injection.md)
make lint-selftest     # prove the package-boundary lint rules still fire
make cover-check       # 70 % coverage gate on the gated packages that exist

make dev-up            # start postgres, timescaledb and kafka and wait until healthy (PROFILE=streaming: timescaledb + kafka)
make topics           # create the Kafka topics (deploy/kafka/topics.yaml); safe to rerun
make dev-down          # stop every Compose container; data is kept in Docker volumes
make dev-reset         # delete every Compose volume and start the databases fresh (re-runs the init SQL)
make stack-up STACK=core   # the whole platform in containers, profiles below (default STACK=full); stack-down
make demo              # full stack + seed + the headline scenarios, unattended (docs/guides/quickstart.md)
make images-check      # build every image; non-root, HEALTHCHECK, sizes; compose-check validates every profile
make psql              # psql into flowforge as the flowforge role
make psql-md           # psql into marketdata as the md role
make logs              # follow the stack's logs
```

## Local databases

`make dev-up` starts two Postgres-family servers from `docker-compose.yml` (ADR-013). Ports are published on `127.0.0.1` only, and every credential is a dev-only constant.

| Service | Image | Host port | Databases | Roles (user / password) | Extensions |
|---|---|---|---|---|---|
| `postgres` | `pgvector/pgvector:0.8.7-pg16` | `5432` (`FF_DEV_PG_PORT`) | `flowforge`, `aiops` | `flowforge`/`flowforge` owns `flowforge`; `aiops`/`aiops` owns `aiops`; admin `postgres`/`postgres` | `vector` in `aiops` |
| `timescaledb` | `timescale/timescaledb:2.31.0-pg16` | `5433` (`FF_DEV_MD_PORT`) | `marketdata` | `md`/`md` (admin) | `timescaledb` |

Kafka runs beside them (`apache/kafka:4.1.1`, single broker in KRaft mode, profile `streaming`): `localhost:19092` from the host (`FF_DEV_KAFKA_PORT`), `kafka:9092` inside Compose, no credentials. Create its topics with `make topics`; the topics, envelope and client are in [`architecture/event-schemas.md`](architecture/event-schemas.md).

The connection strings the services use are in [`.env.example`](../.env.example) and `00E` §6; how services load them is in [`configuration.md`](configuration.md). After `make dev-up`, run `make migrate-up` to create the `flowforge` schema; the schema and migration rules are in [`architecture/database.md`](architecture/database.md). The `postgres` server's roles and databases come from `deploy/docker/postgres-init/`, which runs only when the volume is first created.

### Compose profiles

Task 09.02 split `docker-compose.yml` into profiles that each boot on their own, healthy, in order (one-shot jobs for the migrations, the Kafka topics and the knowledge base first). Every FlowForge container runs as a non-root user with a read-only root filesystem, no capabilities and a memory limit.

| Profile | Services | Memory limits (long-running services) |
|---|---|---|
| `core` | `postgres`, `timescaledb`, `flowforge-migrate`, `flowforge-migrate-md`, `flowforge-api-local` + `scheduler-local` (`FF_COORDINATION=local`; the API answers as `flowforge-api`), `worker-bootstrap`, `worker-1..2`. No Kafka, no Raft | 2.0 GiB |
| `ha` | the control plane on Raft instead of `core`'s: `raft-1..3`, `flowforge-api` and `scheduler-1..3` (`FF_COORDINATION=raft`), plus `core`'s databases, migrations and workers (04.07; `make failover-up`) | 3.25 GiB |
| `streaming` | `timescaledb`, `flowforge-migrate-md`, `kafka`, `kafka-topics` (job), `processor` (05.x) | 2.0 GiB |
| `producer` | `producer`, a continuous tick feed, on demand: `docker compose --profile streaming --profile producer up -d producer` | 128 MiB |
| `ai` | `postgres`, `ai-init` (job: migrations and the knowledge-base sync), `ai-ops` in mock mode (06.x) | 1.0 GiB |
| `ui` | `web`: the dashboard on `127.0.0.1:8088` (`FF_DEV_WEB_PORT`), proxying `/api` to `flowforge-api` | 64 MiB |
| `observability` | `prometheus`, `grafana`, `jaeger`, `alertmanager`, `alert-sink`, the Postgres exporters (08.x); the Kafka exporter runs only in `full`, where Kafka always runs | 1.6 GiB |
| `full` | everything: `ha` + `streaming` + `ai` + `ui` + `observability` + the Kafka exporter; 8 GB of Docker memory recommended | 7.0 GiB |
| `raft` | `raft-1..3` only: the Raft KV on its own (`make raft-up`, the Raft tests) | 768 MiB |

`core` and `ha` are alternatives: both run an API that answers as `flowforge-api` on port 8080, so starting both fails on the port rather than mixing coordination modes. Going from `ha` or `full` back to `core` needs fresh volumes (`make dev-reset`): a database fenced by a Raft epoch refuses a local scheduler.

`make dev-up` starts only `postgres`, `timescaledb` and `kafka` (the services of `PROFILE`, default `core streaming`) for services run on the host and the test suites. `make stack-up STACK="core ui"` starts whole profiles; `make dev-down` stops everything.

## Integration tests

Integration tests carry the `integration` build tag, so `make test` skips them and `make test-integration` runs them. They get databases from `internal/testutil` (see `go doc ./internal/testutil`):

- **Default:** `testutil` starts throwaway containers from the same pinned images with testcontainers-go, once per test binary. Each test gets its own `test_<hex>` database, dropped when the test ends.
- **Reuse the Compose databases:** set admin DSNs in URL form and the helpers create their per-test databases there instead:

  ```bash
  make dev-up
  FF_TEST_PG_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  FF_TEST_MD_DSN='postgres://md:md@localhost:5433/postgres?sslmode=disable' \
  make test-integration
  ```

- **No Docker:** the database tests skip with a message. Set `FF_TEST_REQUIRE_DOCKER=1` to make them fail instead; CI sets it.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `make dev-up` fails with "port is already allocated" | Another container or a local Postgres holds 5432 or 5433. Pick free ports: `FF_DEV_PG_PORT=55432 FF_DEV_MD_PORT=55433 make dev-up` (or set them in `.env`), and use those ports in your DSNs. |
| A database or role from the table is missing | The init SQL runs only on a new volume. Run `make dev-reset` (this deletes the local data). |
| Integration tests are all skipped | Docker isn't running or reachable. Start Docker Desktop, or point `FF_TEST_PG_DSN`/`FF_TEST_MD_DSN` at running servers. |
| `admin DSN must be a postgres:// URL` | `FF_TEST_*_DSN` is in keyword form (`host=… user=…`); use the URL form shown above. |
| `goleak: found unexpected goroutines` | A test left a goroutine running. `testutil.LeakCheck` already ignores the testcontainers reaper; anything else is a real leak to fix. |
