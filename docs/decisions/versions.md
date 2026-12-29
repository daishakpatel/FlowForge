# Versions

The one place agents record the versions they choose (`00C` §2.6, §10.3). Add a row whenever a task adds or upgrades a module, tool, image or action; keep older rows when a later task upgrades.

| Component | Version | Date | Task | Notes |
|---|---|---|---|---|
| Go module path | `github.com/daishakpatel/flowforge` | 2026-11-05 | 01.01 | Lowercase form of the GitHub repo `daishakpatel/FlowForge`. |
| Go | 1.27.3 | 2026-11-05 | 01.01 | `go` directive in `go.mod`; CI reads it via `go-version-file`. No separate `toolchain` line: `go mod tidy` drops it when it equals the `go` version. |
| golangci-lint | 2.15.0 | 2026-11-05 | 01.01 | v2 config schema. Pinned in `Makefile` (`GOLANGCI_LINT_VERSION`, warns on mismatch) and in CI. |
| actions/checkout | v7.0.1 (`3d3c42e5aac5ba805825da76410c181273ba90b1`) | 2026-11-05 | 01.01 | Pinned by commit SHA. |
| actions/setup-go | v7.0.0 (`b7ad1dad31e06c5925ef5d2fc7ad053ef454303e`) | 2026-11-05 | 01.01 | Pinned by commit SHA. |
| golangci/golangci-lint-action | v9.3.0 (`ba0d7d2ec06a0ea1cb5fa41b2e4a3ab91d21278a`) | 2026-11-05 | 01.01 | `install-only: true`; CI then runs `make lint` and `make lint-selftest`. |
| actions/upload-artifact | v7.0.2 (`cf430e030ddbb5b0abf93d22962f4752f3646cd9`) | 2026-11-05 | 01.01 | Uploads `coverage.out`. |
| actionlint | 1.7.12 | 2026-11-05 | 01.01 | Local workflow validation only; not run in CI. |
| shellcheck | 0.11.0 | 2026-11-05 | 01.01 | Local script validation only; not run in CI. |
| Image `pgvector/pgvector` | `0.8.7-pg16` | 2026-11-06 | 01.02 | Compose `postgres` and `internal/testutil` (`PGImage`, also used by `test/e2e`); keep both in step. PostgreSQL 16 + pgvector 0.8.7. |
| Image `timescale/timescaledb` | `2.31.0-pg16` | 2026-11-06 | 01.02 | Compose `timescaledb` and `internal/testutil` (`tsImage`); keep both in step. Telemetry off in Compose. |
| `github.com/testcontainers/testcontainers-go` (+ `modules/postgres`) | v0.45.0 | 2026-11-06 | 01.02 | MIT. Starts throwaway database containers; pulls `testcontainers/ryuk:0.14.0` to clean them up. |
| `github.com/jackc/pgx/v5` | v5.12.0 | 2026-11-06 | 01.02 | MIT. Used by `internal/testutil` for admin connections; 02.03 uses it for the app. |
| `go.uber.org/goleak` | v1.3.0 | 2026-11-06 | 01.02 | MIT. `testutil.LeakCheck`. |
| `github.com/pressly/goose/v3` | v3.29.0 | 2026-11-08 | 02.01 | MIT. Library only (no goose CLI); approved stack. Adds `mfridman/interpolate`, `sethvargo/go-retry`, `golang.org/x/sync`, `go.uber.org/multierr`; its minimums raised `otel` to v1.47.0, `otelhttp` to v0.72.0, `logrus` to v1.10.2, `go-winio` to v0.6.3. `modernc.org/sqlite` appears in `go.sum` only, for goose's own tests. |
| sqlc | v1.31.1 | 2026-11-08 | 02.01 | MIT. Code generator, not a module dependency. `SQLC_VERSION` in the Makefile (`make sqlc` refuses other versions) and the CI `sqlc-drift` job; install with `go install github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1` (needs cgo). |
| `github.com/oklog/ulid/v2` | v2.1.2 | 2026-11-07 | 01.04 | Apache-2.0. `internal/ids`; named by task 01.04. |
| `github.com/prometheus/client_golang` | v1.25.0 | 2026-11-07 | 01.04 | Apache-2.0. `internal/obs`; approved stack (`00C` §10.3). Pulls `client_model` v0.6.3, `common` v0.72.0, `procfs` v0.22.0. |
| `google.golang.org/grpc` | v1.85.0 | 2026-11-07 | 01.04 | Apache-2.0. Only `grpc/codes` so far (`apperrors.GRPCCode`); approved stack. Was indirect at v1.67.0. Its minimum versions raised these indirect modules: `protobuf` v1.36.12, `otel` v1.45.0, `go-logr/logr` v1.4.4, `klauspost/compress` v1.20.1. |
| `go.yaml.in/yaml/v3` | v3.0.5 | 2026-11-07 | 01.03 | MIT + Apache-2.0. Parses the `FF_CONFIG_FILE` YAML layer in `internal/config`; the standard library has no YAML. Maintained successor of `gopkg.in/yaml.v3`; was already in `go.sum` as an indirect dependency of testcontainers, now direct. |
| `github.com/go-chi/chi/v5` | v5.5.0 | 2026-11-11 | 02.04 | MIT. HTTP router for `internal/api/rest`; approved stack (`00C` §10.3). No transitive dependencies. |
| `github.com/getkin/kin-openapi` | v0.153.0 | 2026-11-11 | 02.04 | MIT. Validates `api/openapi/flowforge.v1.yaml` (OpenAPI 3.1) and checks real responses against it in tests (`make openapi-check`); named by task 02.04. Only test code imports it, so it isn't linked into the binaries. Pulls `santhosh-tekuri/jsonschema/v6` v6.0.3 (JSON Schema 2020-12, Apache-2.0), `go.yaml.in/yaml/v4` v4.0.0 (Apache-2.0), `go-openapi/jsonpointer` v0.22.5 and `go-openapi/swag/jsonname` v0.25.5 (Apache-2.0). |
| `github.com/kylelemons/godebug` | v1.1.0 | 2026-11-11 | 02.05 | Apache-2.0. Indirect, test-only: pulled in by `prometheus/client_golang/prometheus/testutil`, which `internal/api/rest` tests use to read a counter. |
| buf | 1.75.0 | 2026-11-11 | 03.01 | Apache-2.0. Proto lint, generation and breaking-change checks; `BUF_VERSION` in the Makefile (`make proto` refuses other versions) and the CI `proto` job. Install: `go install github.com/bufbuild/buf/cmd/buf@v1.75.0`. |
| protoc-gen-go | v1.36.12 | 2026-11-11 | 03.01 | BSD-3-Clause. Matches the `google.golang.org/protobuf` runtime (now a direct dependency, v1.36.12). `PROTOC_GEN_GO_VERSION` in the Makefile. |
| protoc-gen-go-grpc | v1.6.2 | 2026-11-11 | 03.01 | Apache-2.0. `PROTOC_GEN_GO_GRPC_VERSION` in the Makefile; generated code targets `google.golang.org/grpc` v1.85.0 (already pinned). |
| `google.golang.org/genproto/googleapis/rpc` | v0.0.0-20261005182115-fad411399dd8 | 2026-11-11 | 03.01 | Apache-2.0. `errdetails.ErrorInfo` on worker gRPC errors; was an indirect dependency of grpc, now direct at the same version. |
| `github.com/robfig/cron/v3` | v3.0.1 | 2026-11-17 | 03.08 | MIT. Cron expression parser for `internal/cron`, named by task 03.08; used as the parser only (`NewParser` and `SpecSchedule.Next` on naive wall-clock time), never its scheduler. No transitive dependencies. Latest release. |
| `go.etcd.io/raft/v3` | v3.7.0 | 2026-11-19 | 04.01 | Apache-2.0. ADR-002's standalone module path resolves (`go list -m -versions`), so the legacy `go.etcd.io/etcd/raft/v3` is not used. v3.7's `raftpb` is built on `google.golang.org/protobuf` (proto2, pointer fields), and `raft.Storage` takes and returns pointers (`*pb.HardState`, `[]*pb.Entry`, `*pb.Snapshot`). |
| `github.com/anishathalye/porcupine` | v1.3.1 | 2026-11-21 | 04.04 | MIT. Linearizability checker in the 00C §10.3 approved stack; test-only (`internal/testutil/porcupine`, `test/fault/raft`). Its `NondeterministicModel` models writes whose outcome is unknown. |
| Image `golang` | 1.27.3-bookworm | 2026-11-22 | 04.06 | Build stage of `deploy/docker/Dockerfile.raft` (the Go service image pattern); matches `go.mod`'s Go version. Digest pinning is 09.02. |
| Image `gcr.io/distroless/static-debian12` | nonroot | 2026-11-22 | 04.06 | Runtime stage of `Dockerfile.raft`: static binary, uid 65532, no shell. Digest pinning is 09.02. |
| Image `curlimages/curl` | 8.11.1 | 2026-11-22 | 04.07 | Compose `worker-bootstrap` only (dev): creates the workers' API key. `Dockerfile.service` reuses the two images above. |
| `go.etcd.io/bbolt` | v1.5.0 | 2026-11-19 | 04.01 | MIT. Durable Raft storage (`internal/raftkv/storage.Bolt`); opened with `NoSync: false`, so every commit fsyncs. |
| `github.com/twmb/franz-go` | v1.22.3 | 2026-11-24 | 05.01 | BSD-3-Clause. Kafka client (`internal/kafka`), approved stack (ADR-010). Pulls `pkg/kmsg` v1.15.1 and `pierrec/lz4/v4` v4.1.33 (BSD-3-Clause); raised indirect `klauspost/compress` from v1.20.1 to v1.20.3. |
| `github.com/twmb/franz-go/pkg/kadm` | v1.20.0 | 2026-11-24 | 05.01 | BSD-3-Clause. Kafka admin client: topic bootstrap (`kafka.EnsureTopics`) and `kafkatest`. |
| `github.com/santhosh-tekuri/jsonschema/v6` | v6.0.3 | 2026-11-24 | 05.01 | Apache-2.0. Was indirect (kin-openapi, 02.04); now direct: `pkg/events.Registry` validates the event schemas (draft 2020-12). |
| `golang.org/x/text` | v0.43.0 | 2026-11-24 | 05.01 | BSD-3-Clause. Was indirect; now direct: `message.Printer` renders jsonschema violation messages in `pkg/events`. |
| `github.com/testcontainers/testcontainers-go` | v0.45.0 | 2026-11-24 | 05.01 | Was indirect; now direct: `kafkatest` starts the Kafka container with the generic API (the `modules/kafka` module supports only Confluent's image, so it is not used). |
| Image `apache/kafka` | `4.1.1` | 2026-11-24 | 05.01 | Apache-2.0. Compose `kafka` (KRaft, single broker) and `internal/kafka/kafkatest` (`Image`); keep both in step. |
| `github.com/shopspring/decimal` | v1.5.0 | 2026-11-24 | 05.02 | MIT. Exact decimal prices in `internal/stream/domain` (00A amendment 05.02). Was already in `go.sum` as an indirect dependency at this version; now direct, not upgraded. |
| Python | 3.12.14 | 2026-12-06 | 06.01 | `services/aiops` (`requires-python >=3.12,<3.13`); uv provisions it locally and in CI. |
| uv | 0.12.19 | 2026-12-06 | 06.01 | Apache-2.0/MIT. Python package manager and runner for `services/aiops`; every `make ai-*` target runs `uv run --frozen` from `uv.lock`. CI installs it with pip (`UV_VERSION` in the `aiops` job). |
| Image `ghcr.io/astral-sh/uv` | 0.12.19 | 2026-12-06 | 06.01 | Copies the `uv` binary into the build stage of `deploy/docker/Dockerfile.aiops`. Digest pinning is 09.02. |
| Image `python` | 3.12.14-slim-bookworm | 2026-12-06 | 06.01 | Build and runtime stages of `Dockerfile.aiops`; runs as uid 10001. Digest pinning is 09.02. |
| `fastapi` | 0.165.2 | 2026-12-06 | 06.01 | MIT. AI service HTTP app; approved stack. Brings `starlette`. |
| `uvicorn` | 0.55.0 | 2026-12-06 | 06.01 | BSD-3-Clause. ASGI server (`uvicorn --factory aiops.api.main:build`). |
| `pydantic` / `pydantic-settings` | 2.14.4 / 2.16.4 | 2026-12-06 | 06.01 | MIT. Schemas and the `AI_*` settings; approved stack (Pydantic v2). |
| `prometheus-client` | 0.26.0 | 2026-12-06 | 06.01 | Apache-2.0 AND BSD-2-Clause. `/metrics`, on a per-app registry. |
| `httpx` | 0.29.0 | 2026-12-06 | 06.01 | BSD-3-Clause. The OpenAI-compatible adapters' HTTP client (no SDK). |
| `psycopg[binary,pool]` / `psycopg-pool` | 3.3.9 / 3.3.3 | 2026-12-06 | 06.01 | LGPL-3.0-only, used unmodified as a library; named in the `00C` §10.3 approved Python stack ("SQLAlchemy/psycopg"). The investigation store's async pool. |
| `alembic` / `sqlalchemy` | 1.20.1 / 2.1.10 | 2026-12-06 | 06.01 | MIT. `aiops` migrations (task 06.01 §4 chooses alembic); SQLAlchemy is only alembic's engine, with raw-SQL migrations and no ORM models. |
| `anthropic` (extra `live`) | 2.17.0 | 2026-12-06 | 06.01 | Apache-2.0. `AnthropicLLM`, imported lazily only when `AI_MODE=live`. Pulls `httpx2` 2.18.0 (BSD-3-Clause), whose `MockTransport` the adapter tests use. |
| `pytest` / `pytest-asyncio` / `pytest-socket` | 9.2.0 / 1.5.0 / 0.8.1 | 2026-12-06 | 06.01 | MIT / Apache-2.0 / MIT. Dev group; `--disable-socket` makes any real network call fail the suite. |
| `ruff` / `mypy` | 0.17.6 / 2.4.1 | 2026-12-06 | 06.01 | MIT. Dev group; `make ai-lint` (mypy strict on `aiops.core` and `aiops.api`). |
| `testcontainers[postgres]` (Python) | 4.15.0 | 2026-12-06 | 06.01 | Apache-2.0. Dev group; `make ai-test-integration` starts the `pgvector/pgvector` image pinned above. |
| `langchain-core` | 1.9.3 | 2026-12-09 | 06.03 | MIT. `BaseRetriever` and `Document` for `PgVectorRetriever`; approved stack (LangChain). Pulls `langsmith` 0.16.10 (MIT), which sends nothing unless `LANGSMITH_TRACING` is set (the service never sets it), plus `jsonpatch`, `orjson`, `tenacity`. |
| `langgraph` | 1.3.1 | 2026-12-09 | 06.05 | MIT. `StateGraph` for the investigation graph ([AI investigation graph](../architecture/ai-investigation-graph.md)); approved stack. Pulls `langgraph-checkpoint` 4.3.2, `langgraph-prebuilt` 1.1.3 and `langgraph-sdk` 0.4.15 (MIT; the service uses no checkpointer, prebuilt agent or server) and `ormsgpack` 1.13.1 (Apache-2.0 or MIT). |
| `langchain-text-splitters` | 1.2.0 | 2026-12-09 | 06.03 | MIT. `RecursiveCharacterTextSplitter` (800/100) for the knowledge base's size split. |
| `pyyaml` | 6.0.4 | 2026-12-09 | 06.03 | MIT. Front matter and `kb/sources.yaml` (`yaml.safe_load` only). |
| `types-pyyaml` | 6.0.12.20261206 | 2026-12-09 | 06.03 | Apache-2.0. Dev group; PyYAML's type stubs for mypy (strict on `aiops.kb` too). |
| Node.js | 24.21.0 | 2026-12-11 | 07.01 | The dashboard (`web/`). `engines` asks for ≥ 22.12 (Vite 8); CI (`actions/setup-node`) and `Dockerfile.web` use 24.21.0. npm 11.19.0; `web/package-lock.json` pins the whole tree and `make web-install` runs `npm ci`. |
| actions/setup-node | v7.2.0 (`8fccf151e3ba8038c300f83b40c8fd1e94f9c5ce`) | 2026-12-11 | 07.01 | Pinned by commit SHA; the CI `web` job, with the npm cache keyed on `web/package-lock.json`. |
| Image `node` | `24.21.0-alpine` | 2026-12-11 | 07.01 | Build stage of `deploy/docker/Dockerfile.web`. |
| Image `nginxinc/nginx-unprivileged` | `1.30.2-alpine` | 2026-12-11 | 07.01 | Serves `web/dist` as a non-root user on 8080 and proxies `/api` (buffering off for SSE); stable line. |
| `react`, `react-dom` | 18.3.1 | 2026-12-11 | 07.01 | MIT. Named by task 07.01 (React 18). |
| `react-router` | 7.18.7 | 2026-12-11 | 07.01 | MIT. Routing with per-route error boundaries. The newest major (8) requires React 19, so 7.x, the newest line that supports React 18. |
| `@tanstack/react-query` | 5.108.7 | 2026-12-11 | 07.01 | MIT. All server state; SSE events invalidate its queries. |
| `zustand` | 5.1.0 | 2026-12-11 | 07.01 | MIT. The session (API key and identity) only. |
| `@xyflow/react` | 13.1.0 | 2026-12-11 | 07.02 | MIT. The run page's task graph (React Flow): read-only nodes and edges, themed through its CSS variables. Loaded with the run page only (its own chunk). |
| `@dagrejs/dagre` | 3.1.5 | 2026-12-11 | 07.02 | MIT. Left-to-right layout of the task graph; laid out again only when the graph's shape changes. Ships its own types. |
| `typescript` | 5.9.3 | 2026-12-11 | 07.01 | Apache-2.0. Strict. 5.x because `typescript-eslint` 8 and `openapi-typescript` 7 do not support TypeScript 7 yet. |
| `vite`, `@vitejs/plugin-react` | 8.4.2, 6.3.1 | 2026-12-11 | 07.01 | MIT. Build and dev server; the dev and preview servers proxy `/api` to `FF_WEB_API_URL`. |
| `vitest`, `jsdom` | 5.1.2, 31.2.0 | 2026-12-11 | 07.01 | MIT. Unit and component tests (`make web-test`); no network. |
| `@testing-library/react`, `/dom`, `/user-event`, `/jest-dom` | 16.3.3, 10.4.2, 14.6.15, 8.0.0 | 2026-12-11 | 07.01 | MIT. Component tests by role and label. |
| `axe-core` | 4.14.1 | 2026-12-11 | 07.03 | MPL-2.0. Dev only: the accessibility check in the AI page tests (no critical violations). Not shipped in the bundle. |
| `@playwright/test` | 1.66.0 | 2026-12-11 | 07.01 | Apache-2.0. The smoke flow (`make web-e2e`) against a live control plane; Chromium via `npx playwright install chromium`. |
| `eslint`, `@eslint/js`, `typescript-eslint`, `eslint-plugin-react-hooks`, `globals` | 10.16.0, 10.0.1, 8.75.0, 7.1.1, 17.15.0 | 2026-12-11 | 07.01 | MIT. `strict` type rules, no `any`, no empty `catch`. |
| `prettier` | 3.10.2 | 2026-12-11 | 07.01 | MIT. Print width 110. |
| `openapi-typescript` | 7.13.0 | 2026-12-11 | 07.01 | MIT. Generates `web/src/api/schema.d.ts` from `flowforge.v1.yaml` (`make web-api`; CI drift check `make web-api-check`). |
| `@types/react`, `@types/react-dom`, `@types/node` | 18.3.32, 18.3.7, 24.12.0 | 2026-12-11 | 07.01 | MIT. Type definitions matching React 18 and Node 24. |
| `go.opentelemetry.io/otel`, `otel/sdk`, `otel/trace`, `otel/exporters/otlp/otlptrace/otlptracegrpc` | v1.47.0 | 2026-12-11 | 08.01 | Apache-2.0. Tracing ([tracing](../architecture/tracing.md)); approved stack (ADR-018). `otel` was already indirect at v1.47.0 (goose). The exporter pulls `go.opentelemetry.io/proto/otlp` v1.11.0, `grpc-ecosystem/grpc-gateway/v2` v2.30.0 and `cenkalti/backoff/v5`; grpc-gateway raises `github.com/go-openapi/jsonpointer` (kin-openapi's) from v0.22.5 to **v1.0.0**, with `make openapi-check` and the REST contract tests passing on it. |
| `go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc` | v0.72.0 | 2026-12-11 | 08.01 | Apache-2.0. gRPC stats handlers for the worker API, client and server. |
| `opentelemetry-sdk`, `opentelemetry-exporter-otlp-proto-http` | 1.46.1 | 2026-12-11 | 08.01 | Apache-2.0. The AI service's tracing. OTLP over HTTP rather than gRPC keeps `grpcio` out of the image; pulls `opentelemetry-proto` and `protobuf` 7.37.0. |
| `opentelemetry-instrumentation-fastapi`, `opentelemetry-instrumentation-httpx` | 0.67b1 | 2026-12-11 | 08.01 | Apache-2.0. The AI service's request spans and its FlowForge client (not the model providers'). Pre-1.0 releases: bounded `<0.68`. |
| Image `jaegertracing/jaeger` | `2.23.0` | 2026-12-11 | 08.01 | Apache-2.0. Compose `jaeger`, profile `observability`: Jaeger v2 all-in-one, an OpenTelemetry Collector build that takes OTLP (4317 gRPC, 4318 HTTP) and keeps traces in memory. |
| Image `prom/prometheus` | `v3.17.0` | 2026-12-12 | 08.02 | Apache-2.0. Compose `prometheus`, profile `observability`: scrapes every service, 7 days kept; its `promtool` checks the config and rules in CI. |
| Image `grafana/grafana` | `13.3.3` | 2026-12-12 | 08.02 | AGPL-3.0, run unmodified as a separate dev container. Compose `grafana`, profile `observability`: the provisioned datasource and the nine generated dashboards. |
| Image `danielqsj/kafka-exporter` | `v1.12.0` | 2026-12-12 | 08.02 | Apache-2.0. Compose `kafka-exporter`: consumer-group lag and topic offsets. |
| Image `prom/alertmanager` | `v0.35.1` | 2026-12-12 | 08.03 | Apache-2.0, runs as `nobody`. Compose `alertmanager`, profile `observability`: routes alerts by severity; its `amtool` checks the routing in `make test-alerts`. |
| Image `mendhak/http-https-echo` | `43` | 2026-12-12 | 08.03 | MIT, runs as uid 1000. Compose `alert-sink`, profile `observability`: the demo's pager, logs each Alertmanager webhook it receives. |
| Image `prometheuscommunity/postgres-exporter` | `v0.21.1` | 2026-12-12 | 08.02 | Apache-2.0. Compose `postgres-exporter` and `timescaledb-exporter`: `pg_up`, connections, commits, database size. |
| Go | 1.27.5 | 2026-12-12 | 09.01 | Upgraded from 1.27.3: govulncheck found 7 reachable standard-library vulnerabilities fixed in 1.27.5. |
| Image `golang` | 1.27.5-bookworm | 2026-12-12 | 09.01 | Build stage of `Dockerfile.service` and `Dockerfile.raft`; matches `go.mod`. |
| `golang.org/x/net` | v0.64.0 | 2026-12-12 | 09.01 | BSD-3-Clause, indirect (gRPC, otel). Upgraded from v0.61.0 for a reachable govulncheck finding; its minimums raised `golang.org/x/crypto` to v0.60.0, `x/sync` to v0.25.0, `x/sys` to v0.50.0 and `x/text` to v0.44.0. `go mod tidy` also marked `github.com/prometheus/common` (v0.72.0, unchanged) direct: `internal/obs/catalogue` imports it. |
| govulncheck (`golang.org/x/vuln`) | v1.11.0 | 2026-12-12 | 09.01 | BSD-3-Clause. `security.yml` job `go`, run with `go run …@v1.11.0`. |
| pip-audit | 2.10.1 | 2026-12-12 | 09.01 | Apache-2.0. `security.yml` jobs `python` and `selftest`, run with `uvx`; audits `uv export` of `services/aiops/uv.lock`. |
| Image `zricethezav/gitleaks` | `v8.30.1` | 2026-12-12 | 09.01 | MIT. `security.yml` job `secrets` (full git history), config `.gitleaks.toml`. |
| Image `aquasec/trivy` | `0.77.0` | 2026-12-12 | 09.01 | Apache-2.0. `security.yml` jobs `trivy` (`fs`, vulnerabilities and secrets, high and critical) and `selftest`. |
| Image `anchore/syft` | `v1.57.2` | 2026-12-12 | 09.01 | Apache-2.0. `security.yml` job `trivy`: the SPDX JSON SBOM uploaded as the `sbom` artifact. |
| Image `golang` (build stage) | `1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f` | 2026-12-13 | 09.02 | `Dockerfile.service`, `Dockerfile.raft`: tag and digest pinned (the digest wins; bump both together). |
| Image `gcr.io/distroless/static-debian12` | `nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab` | 2026-12-13 | 09.02 | Runtime stage of every Go image: digest pinned (the 04.06 row's follow-up). UID 65532, no shell; healthchecks run `flowforge-healthcheck` (`cmd/flowforge-healthcheck`) or `flowforge-raft health`. |
| Image `ghcr.io/astral-sh/uv` | `0.12.19@sha256:04d046b13e60d6bcec73cbc5e1cad25d680dea90c8573340950a0ac2d1aef424` | 2026-12-13 | 09.02 | `Dockerfile.aiops` build stage: digest pinned. |
| Image `python` | `3.12.14-slim-trixie@sha256:f77ac9e44ae96ef2c90b8053ea08c31f8be030f824196b0ae4db6d462c84e51f` | 2026-12-13 | 09.02 | `Dockerfile.aiops` build and runtime stages: digest pinned; UID 10001. Moved from `slim-bookworm` (Debian 12) to `slim-trixie` (Debian 13): the same Python release, with 99 high or critical OS findings down to 47, none of which has a fix yet. |
| Image `node` (build stage) | `24.21.0-alpine@sha256:ebfe2f90462722a7a4de65e91990e97fe0d401c70e0e762c5b53302f905ec1c1` | 2026-12-13 | 09.02 | `Dockerfile.web`: digest pinned. |
| Image `nginxinc/nginx-unprivileged` | `1.30.2-alpine@sha256:de3e40ec8b7debd7194fc798d4bbfb102c7f8b012b2c73032816b5f72393acdd` | 2026-12-13 | 09.02 | `Dockerfile.web` runtime stage: digest pinned (the 07.01 row's tag); UID 101. |
| Image `hadolint/hadolint` | `v2.14.0` | 2026-12-13 | 09.02 | GPL-3.0, used only as a CI tool image (`images.yml` job `lint`), never linked or shipped. Lints `deploy/docker/Dockerfile.*`. |
| Image `lycheeverse/lychee` | `0.25.0@sha256:8ee9f98d9812310c5b20b14b8f805df0360acce988ea3cb50fcb3a6a8505643f` | 2026-12-28 | 09.05 | Apache-2.0 / MIT, CI and local tool only (`scripts/docs/check-links.sh`, `make docs-links`): offline link and fragment check of `README.md` and `docs/`. Digest pinned. |
| Image `minlag/mermaid-cli` | `12.0.1@sha256:18938e53497376d524e04b1fc0bf7b6d61a491ce9ff7032bb2855d57155acb10` | 2026-12-28 | 09.05 | MIT, CI and local tool only (`scripts/docs/check-mermaid.sh`, `make docs-mermaid`): renders every Mermaid block. Digest pinned. |
| Image `redocly/cli` | `2.99.0@sha256:6f343e8c70bb5a1419abe420ab89f83d644acfbadd9a87ac90fb0699f5ec121b` | 2026-12-28 | 09.05 | MIT, CI and local tool only (`REDOC_IMAGE` in the Makefile, `make docs-api`): renders the three OpenAPI specs to static HTML, uploaded by the `docs` workflow as the `api-reference` artifact, not committed. Digest pinned. |
| `sigs.k8s.io/kustomize/kustomize/v5` | v5.8.3 | 2026-12-29 | 09.06 | Apache-2.0, tool only (`KUSTOMIZE_VERSION`, `make k8s-tools`): builds the overlays under `deploy/k8s`. `kubectl kustomize` (v5.8.1 in kubectl 1.36) builds them the same. |
| `github.com/yannh/kubeconform` | v0.8.0 | 2026-12-29 | 09.06 | Apache-2.0, tool only (`KUBECONFORM_VERSION`, `make k8s-validate`): strict schema validation against the Kubernetes 1.37.0 schemas of `yannh/kubernetes-json-schema` (downloaded, cached in `tmp/k8s/schemas`). |
| `sigs.k8s.io/kind` | v0.33.0 | 2026-12-29 | 09.06 | Apache-2.0, tool only (`KIND_VERSION`, `make k8s-dry-run`, `make k8s-smoke`). |
| Image `kindest/node` | `v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5` | 2026-12-29 | 09.06 | kind v0.33.0's default node image (`deploy/k8s/kind.sh`, `FF_K8S_NODE_IMAGE`). The manifests use only GA APIs (`apps/v1`, `batch/v1`, `autoscaling/v2`, `policy/v1`, `networking.k8s.io/v1`). |
| Image `curlimages/curl` | `8.11.1@sha256:c1fe1679c34d9784c1b0d1e5f62ac0a79fca01fb6377cdd33e90473c6f9f9a69` | 2026-12-29 | 09.06 | The row above (04.07), now also pinned by digest as the Raft StatefulSet's init container (`deploy/k8s/base/raft.yaml`), which writes the node id. |
