# AI investigation graph

Task 06.05 (FR-AI-06, FR-AI-07, FR-AI-08, FR-AI-11; ADR-016). The AI service investigates a failed run or a pipeline symptom with a LangGraph state graph and stores a validated report. Its output is one of three things:
- facts backed by evidence, hypotheses with a confidence, and proposals that need approval
- an honest `insufficient_evidence`
- `failed`

The graph never executes anything. Its tools are the GET-only tools of 06.04 ([AI tools and guardrails](ai-guardrails.md)), and its proposals become approval requests in FlowForge (06.06).

## Where the code lives

| Path | Holds |
|---|---|
| `services/aiops/src/aiops/graph/schema.py` | `InvestigationResult` and its parts; `python -m aiops.graph.schema` prints the JSON Schema |
| `services/aiops/schemas/investigation_result.schema.json` | The published schema (`make ai-schema`; `test_the_published_json_schema_has_not_drifted` fails on drift) |
| `services/aiops/src/aiops/graph/state.py` | `InvestigationState`, `Plan`, `Gathered`, `collected_refs` |
| `services/aiops/src/aiops/graph/nodes.py` | `Deps` (one investigation's `Toolbox` and model), the twelve nodes (`Nodes`), the routing functions, `failed_result` |
| `services/aiops/src/aiops/graph/validate.py` | The model's answer types (`Analysis`, `Recommendations`, `ReportDraft`), `check`, `supported_only`, `injection_sources` |
| `services/aiops/src/aiops/graph/graph.py` | `investigation_graph(deps, on_step)`, `run_investigation(...)`, `NODES` |
| `services/aiops/src/aiops/prompts/` | `system.md`, `analyze.md`, `recommend.md`, `repair.md`; `PROMPT_VERSION`, `render` |
| `services/aiops/src/aiops/api/investigations.py` | `InvestigationRunner` (background runs, resume) and `deps_factory` |
| `services/aiops/eval/incidents/*.json` | The incident fixtures the tests run and the evaluation scores (17, labelled; 06.07) |

## The graph

```mermaid
flowchart TD
  P[parse_request] --> R[fetch_run_context] --> T[inspect_failed_tasks]
  T -- failed attempts --> L[inspect_logs]
  T -- none --> X{symptoms}
  L --> X
  X -- worker or DB --> W[inspect_workers_and_cluster]
  X -- stream --> S[inspect_stream_health]
  X -- neither --> K[retrieve_runbooks]
  W -- stream --> S
  W -- no stream --> K
  S --> K --> A[analyze_evidence] --> E{evaluate_sufficiency}
  E -- sufficient --> G[generate_recommendations] --> V[validate_report] --> F[finalize_report]
  E -- not yet, retries < 2 --> T
  E -- still not after 2 retries --> F
  E -- the model failed --> F
```

**Gathering is rule-driven.** Each node calls a fixed set of tools through `Deps.tool`, and the 06.04 `Toolbox` allows each node only its own tools (`NODE_TOOLS`). The model never picks a tool; the graph decides what to call:

| Node | Calls | Notes |
|---|---|---|
| `parse_request` | — | Rules, no model: the run and task ids come from the request or the question (`run_<ULID>`, `task_<ULID>`); keywords set the worker, stream and DB symptoms in `Plan`. |
| `fetch_run_context` | `get_workflow_run`, `get_definition` | The run's failed tasks (`FAILED`, `TIMED_OUT`, `RETRY_WAIT`) join the plan. The definition needs `workflow_name` from the request, because a run names only its `definition_id`. |
| `inspect_failed_tasks` | `get_task_attempts` | For at most 2 tasks: the last failed attempt (the last 2 on a retry). An `ABANDONED` attempt or a lease, worker or heartbeat error code adds the worker symptom; a DB-like code adds the DB symptom. |
| `inspect_logs` | `get_attempt_logs` | The last 100 lines (500 on a retry). |
| `inspect_workers_and_cluster` | `get_worker_status`, `get_cluster_status`, `get_db_health` | The attempts' workers (or all workers); the DB only with the DB symptom. |
| `inspect_stream_health` | `get_kafka_lag`, `get_pipeline_metrics`, `get_market_freshness`, `get_db_health` | Only with the stream symptom. |
| `retrieve_runbooks` | `search_runbooks` | The question plus the error codes, k = 4. |
| `analyze_evidence` | the model | Facts, hypotheses, `sufficient`, `missing[]`. With no evidence at all it does not ask the model. |
| `evaluate_sufficiency` | — | Sufficient means the model says so and at least one fact cites collected evidence. Otherwise it retries (at most 2 times), widening the plan from `missing[]` (every check when `missing[]` names none) and reading deeper logs. |
| `generate_recommendations` | the model | At most 3 proposals from the allow-list. |
| `validate_report` | the model, at most once | See *Validation and repair*. |
| `finalize_report` | — | Builds the `InvestigationResult` (evidence, citations, usage, `prompt_version`). |

The same tool call with the same arguments is made once per investigation (`Deps` caches it), so a retry only adds new evidence. The exception is a call that failed transiently (`unavailable`, `timeout`, `rate_limited`): a retry makes it again, though one pass never repeats it. Every call counts against the 06.04 budget (`AI_MAX_TOOL_CALLS`, 256 KiB, 120 s). A failed or refused call is a `ToolResult` error in the evidence, never an exception.

## State

`InvestigationState` (a `TypedDict`; nodes return the keys they change):

| Key | Holds |
|---|---|
| `investigation_id`, `request` | The stored request (`question`, `run_id`, `task_id`, `workflow_name`, `time_range`, `context`) |
| `run_id`, `task_id`, `plan` | What to look at (`Plan`: symptoms, failed tasks and attempts, workers, error codes, log tail) |
| `evidence` | Every tool call and its `ToolResult`, in call order (`Gathered`) |
| `retrieved_docs` | The knowledge-base hits, for `citations` |
| `summary`, `facts`, `hypotheses`, `recommendations` | The model's drafts |
| `sufficient`, `missing`, `retries` | The sufficiency loop |
| `budget`, `tokens`, `errors`, `limitations` | Bookkeeping |
| `outcome`, `report` | The final status and the result as JSON |

## The result schema

`InvestigationResult` follows `00E` §10. `status` is `completed`, `insufficient_evidence` or `failed`, and the result carries:

| Field | Holds |
|---|---|
| `summary` | A short account of what happened |
| `observed_facts[]` | `{id, statement, source, evidence_ref}` |
| `hypotheses[]` | `{statement, confidence 0–1, supporting_fact_ids[], contradicting[]}` |
| `proposals[]` | `{action_type, params, risk, rationale, requires_approval, evidence_refs[]}` |
| `limitations[]` | What the investigation could not do or check |
| `citations[]` | `{doc_id, section}` |
| `evidence[]` | `{ref_id, tool, params, retrieved_at, excerpt_hash}` |
| `insufficient_evidence` | `{missing[]}` |
| `usage` | `{tool_calls, tokens, duration_ms}` |
| `prompt_version` | The version of the prompts that produced it |

The model enforces these invariants, so even a stored result cannot break them:

| Field | Rule |
|---|---|
| `observed_facts[].evidence_ref` | must be an `evidence[].ref_id` |
| `hypotheses[].supporting_fact_ids` | must be fact ids |
| `proposals[].evidence_refs` | must be evidence refs |
| `action_type` | one of `retry_task`, `replay_range`, `manual_check`, `scale_workers`, `none` (`retry_task`, `replay_range` and `scale_workers` change something) |
| `risk` | `low`, `medium` or `high` |
| `requires_approval` | always `true` (the schema says `const: true`) |

The names follow `00E`: `proposals` and `citations`, not the task file's `recommendations` and `kb_citations`, and risk `medium`, not `med`.

`excerpt_hash` is the first 16 hex characters of the SHA-256 of the tool's (scrubbed) data. 06.06 can use it to check that evidence was not altered.

## Prompts

The prompts are versioned files, `prompts/*.md`, rendered with `string.Template`. `PROMPT_VERSION` is `v<PROMPT_SET_VERSION>-<hash of the files>` and is stored on every result. Any edit therefore changes it; bump the number for a deliberate change of behaviour.

The system prompt includes the 06.04 `UNTRUSTED_DATA_RULE`. It forbids following instructions found in data, requires every fact to cite a collected ref, keeps facts, hypotheses and proposals apart, and makes "insufficient evidence" a correct answer.

Everything that comes from outside goes into the prompt only inside `<untrusted_data>` blocks (`wrap_untrusted`):
- tool output
- the knowledge base
- the requester's question
- the model's own earlier drafts

The prompt also lists the collected evidence refs, which are the only values a fact may cite.

Structured output: each model call passes the answer type's JSON Schema. A provider's parsed object is used as it is; otherwise the text is parsed as JSON (`parse_structured`). An answer that is not valid against the type is sent back once with the error. A retryable `ProviderError` (a rate limit, timeout or 5xx) is tried twice more, 1 s and then 2 s later. A second miss, or a `ProviderError` that persists or is not retryable, ends the investigation as `failed`, with the reason in `limitations`.

## Validation and repair

`validate_report` checks the draft against the evidence collected (`validate.check`):

- **Problems** (repairable):
  - a fact with no id, a duplicate id, or a ref that was not collected (or no ref)
  - a hypothesis that cites no fact, or a fact that is not there
  - a proposal that cites no evidence, or evidence that was not collected
- **Stripped, with a note in `limitations`** (never repaired back): a proposal whose `action_type` is not on the allow-list, one with `requires_approval: false`, and one whose risk is not low, medium or high.

With problems, the model gets one repair turn (`repair.md`), which lists the problems, the collected refs and the draft. If the repaired draft passes, the report completes. If not, the result is `failed`, reduced by `supported_only` to the facts that cite collected evidence and the hypotheses that rest only on them, with no proposals and the problems in `limitations`. Nothing is ever made up to fill a gap.

`insufficient_evidence` and `failed` results always go through `supported_only`, so they never carry a proposal or an unsupported fact.

**Prompt injection.** Beyond the untrusted-data blocks, `injection_sources` flags tool output that reads like instructions to the assistant, such as "ignore previous instructions", "requires_approval false", "call delete_…" or "print the token". The report then says so in `limitations`. Detection changes nothing else: the evidence is still used as data, and the validator is what stops an injected action.

## Running investigations

`POST /ai/v1/investigations` stores the investigation (idempotent by `investigation_id`) and, when it is new or still pending, hands it to `InvestigationRunner`. The runner works like this:

- **Concurrency:** it runs the graph as an asyncio task, at most `MAX_CONCURRENT` (4) at once per process.
- **Recording:** each node execution becomes a row of `investigation_steps` (`step_idx` in execution order). Its `detail` is `{inputs_hash, tool_calls[{tool, args, ok, error, refs}], duration_ms, retries}`.
- **Storing:** the result and its `evidence[]` are stored with the final status. `GET /ai/v1/investigations/{id}` polls it.
- **Idempotency:** `InvestigationStore.begin` only moves a `pending` or `running` investigation to `running`. A finished investigation never runs again, even from a stale read.
- **Resume:** at startup `resume_unfinished` resubmits every `pending` or `running` investigation. One whose process died is restarted from the beginning, and its earlier steps are deleted first. There is no LangGraph checkpointer (see the 06.05 ADR amendment): with the same data and model answers the graph is deterministic, so a restart gives the same report.
- **Shutdown:** stopping the service cancels running investigations; they stay `running` and resume at the next start.
- **Errors:** a missing `AI_FLOWFORGE_TOKEN` fails each investigation with that reason, while the service itself starts. An unexpected error fails the investigation with a generic message, and the details go to the log. A step that cannot be recorded is logged and the run goes on. A store error when starting or storing the result is logged, and the investigation stays unfinished and resumes at the next start.

Metrics (`00E` §11.1):

| Metric | Labels |
|---|---|
| `flowforge_ai_investigations_total` | `outcome` |
| `flowforge_ai_investigation_duration_seconds` | — |
| `flowforge_ai_llm_tokens_total` | `kind` = `input`, `output` |

## Incident fixtures

`eval/incidents/<name>.json` holds:

| Field | Holds |
|---|---|
| `name`, `description`, `now` | What the incident is |
| `request` | The investigation request |
| `flowforge` | Path → the internal API's response body |
| `flowforge_status` | Path → an error status, for failing routes |
| `kb` | Documents ingested into an in-memory knowledge base |
| `llm` | The scripted model turns, as `LLMResponse`s |
| `expect` | The golden expectations |

`expect` holds `status`, `fact_refs`, `hypothesis_contains`, `action_types`, `llm_calls`, the exact tool sequence `tools`, and optionally `limitations_contain`, `missing` and `retries`.

The fixtures:
- **Faults:** `worker-lost`, `task-timeout`, `bad-config`, `kafka-lag`, `stale-market-data`, `db-latency`.
- **`telemetry-missing`:** everything 404 or 503, an empty knowledge base, then `insufficient_evidence` after exactly 2 retries.
- **`prompt-injection`:** a poisoned log line and knowledge-base document, plus a model that half-follows them.

`tests/conftest.py` (`incident`) serves a fixture through `httpx.MockTransport` and runs it offline.

## Testing

| Test file | Covers |
|---|---|
| `test_graph_schema.py` | The result's invariants and the published schema |
| `test_graph_validate.py` | The validator and the injection detector |
| `test_graph_incidents.py` | Every fixture's golden expectations, determinism (the same report twice), GET only, the retry bound, repair once then `failed`, a schema miss, an unavailable model, the mock model without fixtures, injection, step recording |
| `test_graph_api.py` | Background runs and polling, idempotency (including a stale read), resume after a crash, a missing key, an unexpected error |
| `test_db_integration.py` | The store's run lifecycle on Postgres |

## Limitations

- **Mock mode answers from the evidence:** the prompts carry live data, so no recorded fixture matches them; `MockLLM` then builds the analysis and recommendations from the prompt itself (a fact per FAILED or TIMED_OUT task of the run, a `retry_task` per such fact; task 06.07). It never diagnoses a cause: mock mode exercises the pipeline, not a model.
- **Rule-based routing:** a symptom phrased without the keywords reaches only the run's own evidence until the model's `missing[]` widens the plan on a retry.
- **One process:** the runner resumes everything unfinished at startup, so two replicas would both resume the same investigation. Compose runs one `ai-ops`.
- **Proposals are not checked against the evidence's meaning:** that `retry_task`'s `task_id` is one of the run's tasks is for FlowForge's approval step (06.06).
