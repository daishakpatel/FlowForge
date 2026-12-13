# Quickstart

FlowForge on one machine with Docker: the whole platform in one command, then the pieces on their own.

## What you need

- Docker with Compose v2.20 or later (the stack uses `depends_on: required: false`), and **8 GB of memory for Docker** for the full stack (`core` alone needs about 2 GB).
- Go (the version in `go.mod`) and `make`, for the demo's `flowforgectl` and for `make test`.
- `curl` and `python3`, which the demo scripts call.
- Free ports on `127.0.0.1`: 5432, 5433, 7001–7003, 8000, 8080, 8088, 9090, 9093, 3000, 16686, 19092. Each `FF_DEV_*_PORT` setting moves one (`docs/configuration.md`).

## The demo: everything, unattended

```bash
make demo
```

This takes about 15 minutes the first time (image builds) and 8 on later runs. In order, it:

1. Builds every image and starts Compose profile `full`, waiting until each service is healthy. The one-shot jobs migrate both databases, create the Kafka topics and sync the AI knowledge base before the services that need them start.
2. Registers the demo workflows (`scripts/demo/seed.sh`; safe to repeat).
3. **Workflow and streaming:** runs `market-data-hourly`. Its worker publishes 6,000 ticks to Kafka, the processor aggregates them into TimescaleDB, and the run checks the batch's quality and succeeds.
4. **Raft:** stops the scheduler leader. Another scheduler takes over through the Raft KV within seconds, and the old one comes back as a standby.
5. **AI:** runs the failure scenario (`scripts/demo/demo-failure.sh`):
   - it pauses the processor, so `market-data-demo` can't catch up and fails;
   - its `ai_investigation` task asks the AI service (mock mode, no model calls) for a report;
   - the run waits in `NEEDS_ATTENTION` with the report's proposals in the approval inbox.

The demo ends by printing the dashboard links: the AI report, the approval inbox and the run. Sign in with the dev admin key `FF_ADMIN_BOOTSTRAP_KEY` from `docker-compose.yml` (`ff_devcompose27_…`; dev-only). The demo scripts call the API with `FF_API_KEY`, which defaults to that key: unset `FF_API_KEY` in your shell if it holds a host-dev key, or the demo fails with 401.

| What | Where |
|---|---|
| Dashboard | <http://127.0.0.1:8088> |
| API | <http://127.0.0.1:8080> (`/api/v1`, OpenAPI in `api/openapi`) |
| Grafana (anonymous viewer) | <http://127.0.0.1:3000> |
| Jaeger | <http://127.0.0.1:16686> |
| Prometheus | <http://127.0.0.1:9090> |
| AI service | <http://127.0.0.1:8000> (needs `FF_AI_TOKEN`) |

`make demo` exits non-zero on the first step that fails, which is how the nightly CI job (`demo`) uses it. Run it again on a running stack with `FF_DEMO_SKIP_UP=1 make demo`, or only the failure scenario with `make demo-failure`.

Stop with `make dev-down` (data kept) or `make dev-reset` (every volume deleted).

## Smaller stacks

Profiles start on their own and become healthy without the others ([profile table](../development.md#compose-profiles)):

```bash
make stack-up STACK=core            # Postgres, TimescaleDB, API, one scheduler, 2 workers: no Kafka, no Raft
make stack-up STACK="core ui"       # plus the dashboard
make stack-up STACK=ha              # the control plane on Raft (3 schedulers, one leader) instead of core's
make stack-up STACK="ha streaming ai ui"
make stack-down STACK=core
```

`core` and `ha` are alternatives, not layers: both serve the API on port 8080. Moving from `ha` or `full` back to `core` needs `make dev-reset`, because a database fenced by a Raft epoch refuses the local scheduler.

To run FlowForge's own processes on the host (development, the test suites), start only the databases and Kafka with `make dev-up`. See `docs/development.md`.

## Images

Every service has a multi-stage image. Each one runs as a non-root user, has a `HEALTHCHECK`, is stamped with its version and commit, and has its base images pinned by digest (`docs/decisions/versions.md`). Compose runs them read-only with no capabilities.

| Image | Built from | Runs as |
|---|---|---|
| `flowforge-api`, `-scheduler`, `-worker`, `-processor`, `-producer`, `-migrate`, `flowforgectl` | `deploy/docker/Dockerfile.service` (`SERVICE=<cmd>`), distroless static | 65532 |
| `flowforge-raft` | `deploy/docker/Dockerfile.raft`, distroless static | 65532 |
| `flowforge-aiops` | `deploy/docker/Dockerfile.aiops`, Python slim | 10001 |
| `flowforge-web` | `deploy/docker/Dockerfile.web`, nginx-unprivileged | 101 |

```bash
make images-check     # build them all; fail on root or a missing HEALTHCHECK; print sizes
make compose-check    # docker compose config for every profile and the secure override
scripts/ci/check-images.sh --boot core   # start core and check every container is healthy and non-root
```

CI (`.github/workflows/images.yml`) runs these checks on every push, lints the Dockerfiles with hadolint, and scans each image with Trivy. HIGH and CRITICAL findings fail the build, apart from the expiring exceptions in `.security/allowlist.yaml`.

## When something is wrong

| Symptom | Fix |
|---|---|
| `make demo` stops at step 1 with a service unhealthy | `docker compose --profile full ps`, then `docker compose --profile full logs <service>`. Too little memory for Docker is the usual cause: `full` needs 8 GB. |
| "port is already allocated" | Something else holds the port. Stop it, or move ours with its `FF_DEV_*_PORT` setting. |
| `scheduler-local` restarts with an epoch error | The volumes come from an `ha`/`full` stack. Run `make dev-reset`. |
| The failure scenario's run ends `FAILED` instead of `NEEDS_ATTENTION` | The AI service is not up: `docker compose --profile full logs ai-ops ai-init`. |
