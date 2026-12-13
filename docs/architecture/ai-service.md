# AI service

`services/aiops` is FlowForge's AI operations copilot: a Python 3.12 FastAPI service that investigates failed runs. Task 06.01 built its skeleton: the HTTP surface, settings, logging and metrics, the provider layer with deterministic mocks, and the `aiops` database. The knowledge base (06.03), read-only tools (06.04) and the investigation graph (06.05) plug into it later. Contracts: `00E` §10 (REST), §13 (database), §6 (settings); decisions: ADR-014, ADR-016.

## Layout

| Path | Holds |
|---|---|
| `src/aiops/api` | `app.create_app` (routes, auth, error envelope, request ids, metrics middleware), `schemas` (Pydantic v2 request and response models), `main.build` (the uvicorn factory), `openapi` (export and drift check), `investigations` (the background runner, 06.05) |
| `src/aiops/core` | `config.Settings`, `errors` (the `AiopsError` hierarchy), `logging` (JSON lines), `metrics.Metrics`, `ids.new_id` |
| `src/aiops/providers` | `base` (the `LLMProvider` and `EmbeddingProvider` protocols and their message types), `mock` (`MockLLM`, `ScriptedLLM`, `HashEmbedding`), `anthropic`, `openai_compat`, `factory.build_providers` |
| `src/aiops/db` | `store` (the `InvestigationStore` seam, its Postgres and in-memory implementations, `check_embedding_dimension`) |
| `src/aiops/kb` | The knowledge base: corpus loading, chunking, ingestion, the retriever ([AI knowledge base](ai-kb.md), 06.03) |
| `src/aiops/tools` | The investigation tools and their guardrails ([AI tools and guardrails](ai-guardrails.md), 06.04) |
| `src/aiops/graph`, `src/aiops/prompts` | The investigation graph, its result schema and its versioned prompts ([AI investigation graph](ai-investigation-graph.md), 06.05) |
| `src/aiops/eval` | The evaluation harness, metrics, runner and report (06.07; docs/testing/ai-evaluation.md) |
| `migrations/` | Alembic environment and revisions of the `aiops` database |
| `tests/` | Unit tests (no network) and `integration`-marked tests (Docker) |

Dependencies are locked in `services/aiops/uv.lock`; every `make ai-*` target runs `uv run --frozen` ([versions](../decisions/versions.md)).

## Modes

```mermaid
flowchart LR
  env[AI_* environment] --> S[Settings.load]
  S -->|AI_MODE=mock| M[MockLLM + HashEmbedding]
  S -->|AI_MODE=live| L[AnthropicLLM / OpenAICompatLLM + HashEmbedding / OpenAIEmbedding]
  M --> F[build_providers]
  L --> F
  F --> G[investigation graph, 06.05]
```

- **`mock` (the default):** `MockLLM` and `HashEmbedding`. No keys, no SDK import and no network: the demo and every test run this way. Settings refuse a live provider in mock mode.
- **`live`:** opt in with `AI_MODE=live` and a provider. `build_providers` imports the live adapter lazily, so the SDKs are never loaded in mock mode (`test_mock_mode_never_imports_a_live_adapter`). CI never needs live mode.

The settings are in [configuration](../configuration.md#ai-service).

## Provider contracts

Every AI component takes its providers by injection (ADR-016).

- `LLMProvider.complete(messages, tools=None, schema=None) -> LLMResponse`. `LLMResponse` carries `text`, `tool_calls`, `parsed` (the JSON object, when `schema` was given), `stop_reason`, `model` and `usage`. Failures raise `ProviderError(provider=…, retryable=…)`: HTTP 408, 409, 429, 5xx and transport errors are retryable; everything else, including a refusal and invalid structured output, is permanent.
- `EmbeddingProvider.embed(texts) -> list[list[float]]`, with the attribute `dimension`.

| Implementation | Behaviour |
|---|---|
| `MockLLM(fixtures)` | Keys each prompt by SHA-256 (first 16 hex digits) of the canonical messages, tools and schema. Returns `fixtures/<key>.json` (an `LLMResponse`) when it exists, otherwise a deterministic text naming the key. Same prompt, same answer, on every machine. |
| `ScriptedLLM([...])` | Test helper: returns a queue of responses (or raises queued `ProviderError`s) in order, records every call's messages, tools and schema in `calls`, and fails the test once the queue is empty. Used to drive graph branches deterministically. |
| `HashEmbedding(dimension=384)` | Bag of hashed lower-case tokens: each token adds ±1 to one of `dimension` buckets, then the vector is L2-normalized. Texts sharing words have a higher cosine than unrelated texts (`test_hash_embedding_gives_meaningful_similarity`). |
| `AnthropicLLM` | The `anthropic` SDK (extra `live`), credentials from the SDK's own resolution (`ANTHROPIC_API_KEY`): system messages go in `system`, tools as tool definitions, `schema` as structured output (`output_config.format`); a refusal is a permanent error. |
| `OpenAICompatLLM`, `OpenAIEmbedding` | Plain `httpx` against an OpenAI-compatible `/chat/completions` and `/embeddings` (`AI_OPENAI_BASE_URL`). |

`tests/test_providers.py` runs one contract suite (text, tool call, structured output, error classification) against the mocks and against the live adapters with their HTTP transport mocked.

## HTTP surface

Routes are under `/ai/v1` (`00E` §10). The OpenAPI document is served at `/openapi.json` and committed as `api/openapi/aiops.v1.json`: `make ai-openapi` writes it, and `make ai-openapi-check` and `test_openapi_has_not_drifted` fail on drift.

| Route | Behaviour in 06.01 |
|---|---|
| `POST /ai/v1/investigations` | 202 `{investigation_id, status}`; persisted, idempotent by `investigation_id` (generated as `inv_…` when absent), and run in the background ([AI investigation graph](ai-investigation-graph.md), 06.05); the same id never runs twice. |
| `GET /ai/v1/investigations/{investigation_id}` | The stored investigation, or 404. |
| `GET /ai/v1/investigations?limit=` | The newest investigations, `limit` 1–200 (default 50). |
| `POST /ai/v1/knowledge/ingest`, `GET /ai/v1/knowledge/search`, `POST /ai/v1/knowledge/reindex` | Ingest, search and re-embed the knowledge base ([AI knowledge base](ai-kb.md), 06.03). |
| `GET /healthz` | 200 while the process runs. |
| `GET /readyz` | 200 when the database answers `SELECT 1` within 2 s (or no database is configured), else 503. |
| `GET /metrics` | Prometheus text. |

- **Auth:** every `/ai/v1` route needs `Authorization: Bearer <FF_AI_SERVICE_KEY>`, compared in constant time (`hmac.compare_digest`). With no key configured every such request is 401 (fail closed). The ops routes are open. The `ai-readonly` role is FlowForge's, for the tools' calls into FlowForge (06.02, 06.04).
- **Errors:** the `00E` §4 envelope, always with `request_id`. Validation errors are 400 `INVALID_ARGUMENT`; nothing internal reaches the client.
- **Request ids:** `X-Request-ID` is accepted (or generated as `req_…`), echoed, and put on every log line of the request.

Investigation statuses: `pending`, `running`, then one of the `00E` §10 terminal statuses `completed`, `insufficient_evidence` or `failed`.

## Database

The `aiops` database lives on the pgvector Postgres of Compose: `deploy/docker/postgres-init` creates the dev-only `aiops` role, the database and the `vector` extension. Migrations are Alembic revisions with raw SQL (task 06.01 §4 chooses Alembic over goose). `make ai-migrate` runs `alembic upgrade head` against `AI_DB_URL`, and the Compose `ai-ops` service runs it before starting.

Revision `0001` creates the `00E` §13 tables plus two that later tasks use:

| Table | Columns | Notes |
|---|---|---|
| `kb_documents` | `doc_id` pk, `title`, `source_path`, `version`, `content_hash`, `scope`, `tags text[]`, `updated_at`; `doc_type` (0002) | Filled by ingestion ([AI knowledge base](ai-kb.md)). |
| `kb_chunks` | `chunk_id` pk, `doc_id` fk (cascade), `section`, `chunk_idx`, `content`, `embedding vector(384)`, `metadata jsonb`; `content_hash`, generated `tsv` (0002) | `UNIQUE (doc_id, chunk_idx)`; HNSW index on `embedding vector_cosine_ops`; GIN index on `tsv`. |
| `kb_ingest_runs` | `id` pk, `source`, `status`, the run's counts, `error`, `started_at`, `finished_at` | One row per ingest (0002). |
| `investigations` | `id` pk, `request jsonb`, `status` (checked), `result jsonb`, `evidence jsonb`, `created_at`, `completed_at` | Index on `(created_at DESC, id DESC)` for the list. |
| `investigation_steps` | `(investigation_id, step_idx)` pk, `node`, `detail jsonb`, `started_at`, `finished_at` | The graph's step trace (06.05). |
| `eval_runs` | `id` pk, `mode`, `metrics jsonb`, `passed`, `started_at`, `finished_at` | The evaluation harness (06.07). |

Migration 0001 refuses to run without the `vector` extension; 0002 (06.03) adds the knowledge base's columns and `kb_ingest_runs`. Downgrading to base drops the six tables; the extension stays, because postgres-init owns it.

**Embedding dimension.** It is fixed at 384 in the schema. When `AI_DB_URL` is set, startup runs `check_embedding_dimension`, which compares the provider's `dimension` with `kb_chunks.embedding` and stops the service with `DimensionMismatchError` on a mismatch. A provider of another dimension therefore needs a new migration that alters the column, then a reindex (`POST /ai/v1/knowledge/reindex`, 06.03). Without `AI_DB_URL` the service keeps investigations in memory (development only).

## Logging and metrics

Logs are JSON lines on stderr from the `aiops` logger (`ts`, `level`, `msg`, `service`, `logger`, `request_id`, plus any `extra` fields). The startup line prints `Settings.redacted()`, with secrets as `***`.

Metrics, on a per-app registry (`00E` §11.1): `flowforge_ai_http_requests_total{method,route,status}`, `flowforge_ai_http_request_duration_seconds{route}` (`route` is the route template, never the raw path) and `flowforge_ai_provider_calls_total{provider,outcome}` (defined, not yet counted); the tools' and investigations' metrics are in their documents.

## Testing

| Command | Runs |
|---|---|
| `make ai-lint` | `ruff check`, `ruff format --check`, `mypy` (strict on `aiops.core`, `aiops.api`, `aiops.kb`, `aiops.tools`, `aiops.graph` and `aiops.prompts`) |
| `make ai-test` | The unit tests. pytest-socket (`--disable-socket`) makes any real network call fail the suite (`test_a_real_network_call_is_blocked`). |
| `make ai-test-integration` | The `integration` tests on a `pgvector/pgvector` testcontainer: migration up and down, the dimension check, the Postgres store. |
| `make ai-openapi-check` | The OpenAPI drift check. |

CI runs all four in the `aiops` job of `.github/workflows/go.yml`. The image is `deploy/docker/Dockerfile.aiops` (uid 10001); Compose runs it as `ai-ops` in the `ai` and `full` profiles, in mock mode.

## Limitations

- `GET /ai/v1/investigations` takes `limit` only; `next_cursor` is always null until a later task adds cursor paging.
- In `AI_MODE=mock`, `MockLLM` answers an unrecorded analysis or recommendations prompt from the prompt's own evidence (06.07), so an investigation of a failed run completes with a `retry_task` proposal; it does not diagnose causes.
- `AI_FLOWFORGE_URL` points at `flowforge-api`, which Compose runs in the `core`, `ha` and `full` profiles: with `--profile ai` alone the tools (06.04) have no FlowForge to call.
