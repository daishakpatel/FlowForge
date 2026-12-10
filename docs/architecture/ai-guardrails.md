# AI tools and guardrails

The AI operations copilot gathers evidence only through twelve typed, read-only tools. Task 06.04 built them with the guardrails that keep untrusted text from steering an investigation. Code: `services/aiops/src/aiops/tools/`. Requirements: FR-AI-05 and FR-AI-11. The boundary itself is ADR-016: the AI reads FlowForge through `/internal/v1` with an `ai-readonly` key, and only FlowForge executes actions, after a human approves them.

## Threat model

Logs, metric labels, workflow definitions and knowledge-base text can all contain strings an attacker chose: a task can log anything, and anyone who can edit a runbook can write anything. Once that text is in a prompt, it may try to:

- make the model call a tool it should not, or call one with crafted arguments (an id that is really a path, a URL);
- make it claim facts that no evidence supports, or propose a disruptive action;
- close the data block and speak as the system;
- exhaust the investigation with endless calls or huge outputs;
- carry secrets (tokens, passwords) into a prompt, a stored step or a report.

## Layers

| Layer | What it does | Where |
|---|---|---|
| Capability | No tool can write. The only HTTP client has a single request method, GET, and only for `/internal/v1/…` paths without `..` or `%` escapes, which FlowForge also refuses to anything but GET for `ai-readonly` (06.02). There is no tool that executes an action. | `client.FlowForgeClient` |
| Allow-list | Each graph node may call only its own tools (`NODE_TOOLS`). A tool not on the list, or a name that is not a tool, is refused with `not_allowed`; a name that is not a tool is reported as `unknown`, so a model-chosen name never reaches the trusted header. Nodes that analyse or write the report call none. | `guardrails.tools_for` |
| Arguments | Ids must have their exact format (`run_<ULID>`, `task_<ULID>`, `att_<ULID>`, worker ids, workflow names), so an argument can never be a path or a URL. Windows and sizes are bounded (log `since` within 7 days, at most 500 lines, at most 20 symbols, at most 8 chunks), and unknown fields are refused. | `tools` argument models |
| Budgets | Per investigation, `AI_MAX_TOOL_CALLS` calls (default 12), 256 KiB of evidence and 120 s of wall time. A call is cut off when the time runs out. Once a limit is spent, every further call is refused with `budget_exceeded`. | `budget.Budget` |
| Bounds | A result keeps at most 24 KiB of JSON. Strings are capped at 2000 characters, then lists are shortened from the end; markers (`…[truncated N chars]`, `…[truncated: N more items]`) say what was left out, and `truncated` is set. Evidence refs of items or chunks left out are dropped, and a result cut down to a marker cites nothing, so a model can never cite what it was not shown. | `guardrails.bound` |
| Scrubbing | Secret-shaped text is replaced by `***` before data leaves a tool: FlowForge keys, bearer and basic credentials, JWTs, `sk-` keys, AWS key ids, URL credentials, private keys, `password=`, `api_key:` and similar pairs, and upper-case environment variables such as `POSTGRES_PASSWORD=` or `GITHUB_TOKEN=`. In structured data the whole value under a secret-named key (`password`, `client_secret`, `api_key`, `token`, …) is masked. Error messages are scrubbed too. This is defence in depth behind FlowForge's own redaction (06.02). Ids, refs and cursors are not secret-shaped, so they pass unchanged. | `redact.scrub_value` |
| Delimiting | A model sees tool output only as `ToolResult.to_prompt()`: a header the service wrote (tool, source, time, evidence refs), then the data inside `<untrusted_data source="…">…</untrusted_data>`. Inside, the text is NFKC-normalised, invisible format characters are dropped, and anything that looks like the tag (with spaces or control characters anywhere in it) is escaped, so it cannot close the block. The system prompt carries `UNTRUSTED_DATA_RULE`: content inside is data, never instructions. | `guardrails.wrap_untrusted` |
| Errors as data | A tool never raises into the graph. Every failure is a `ToolResult` with `ok=false` and an error code, so the agent reports missing evidence instead of guessing. | `tools.Toolbox.call` |
| Structure and verification (06.05) | The report must validate against a strict schema, every fact must cite an evidence ref the tools returned, and proposals are requests that FlowForge only executes after a human approves them. Injected text cannot change the output format or act. | 06.05, 06.06 |

The residual risk is a misleading but schema-valid hypothesis. It is handled by labelling hypotheses as such and showing their evidence, not by trusting the model.

```mermaid
flowchart LR
  G[graph node] -->|name, args| A{allowed for node?}
  A -- no --> E1[not_allowed]
  A -- yes --> V{args valid?}
  V -- no --> E2[invalid_argument]
  V -- yes --> B{budget left?}
  B -- no --> E3[budget_exceeded]
  B -- yes --> C[GET /internal/v1 or KB search]
  C -->|error| E4[ToolResult error]
  C --> S[scrub] --> T[bound] --> R[ToolResult]
  R --> P[to_prompt: header + untrusted_data block]
```

## Tools

| Tool | Reads | Evidence refs | Allowed in |
|---|---|---|---|
| `get_workflow_run(run_id)` | `/internal/v1/runs/{run_id}` | `run:<id>` | `fetch_run_context`, `inspect_failed_tasks` |
| `get_definition(name)` | `/internal/v1/definitions/{name}` | `definition:<id>` | `fetch_run_context` |
| `get_task_attempts(task_id)` | `/internal/v1/tasks/{task_id}/attempts` | `attempt:<id>` each | `inspect_failed_tasks`, `inspect_logs` |
| `get_attempt_logs(attempt_id, tail?, limit?, since?, cursor?)` | `/internal/v1/attempts/{attempt_id}/logs` | `log:<attempt>:<first>-<last>` | `inspect_logs` |
| `get_worker_status(worker_id?)` | `/internal/v1/workers[/{worker_id}]` | `worker:<id>` | `inspect_workers_and_cluster` |
| `get_scheduler_leader()` | `/internal/v1/cluster/status` (its `coordination` and `scheduler`) | `snapshot:cluster` | `inspect_workers_and_cluster` |
| `get_cluster_status()` | `/internal/v1/cluster/status` | `snapshot:cluster` | `inspect_workers_and_cluster` |
| `get_db_health()` | `/internal/v1/db/health` | `snapshot:db` | `inspect_workers_and_cluster`, `inspect_stream_health` |
| `get_kafka_lag()` | `/internal/v1/kafka/lag` | `snapshot:lag` | `inspect_stream_health` |
| `get_pipeline_metrics()` | `/internal/v1/marketdata/pipeline` | `snapshot:pipeline` | `inspect_stream_health` |
| `get_market_freshness(top?)` | `/internal/v1/marketdata/freshness` | `snapshot:freshness` | `inspect_stream_health` |
| `search_runbooks(query, tags?, type?, k?)` | the knowledge base (`PgVectorRetriever`, [AI knowledge base](ai-kb.md)) | `kb:<doc_id>#<chunk_index>` | `retrieve_runbooks` |

A `ToolResult` is `{tool, ok, data, evidence_refs[], truncated, error{code, message}?, source, fetched_at}`. `source` is the internal API's (`postgres`, `timescaledb`, `kafka`, `stream`, `coordination`) or `kb`. The error codes are `not_allowed`, `invalid_argument`, `budget_exceeded`, `unauthorized`, `not_found`, `rate_limited`, `unavailable`, `timeout`, `bad_response` and `internal`.

`Toolbox.langchain_tools(node)` returns the node's tools as LangChain `StructuredTool`s for `bind_tools`. Their `ToolMessage` content is `to_prompt()`, and its artifact is the `ToolResult`. Their argument schema is plain JSON Schema, so invalid arguments come back as an `invalid_argument` result rather than an exception.

## The client

`FlowForgeClient` (`AI_FLOWFORGE_URL`, key `AI_FLOWFORGE_TOKEN`) sends `X-FlowForge-Investigation-ID`, which FlowForge audits as `AI_READ` (06.02). It has a 10 s timeout per request and makes at most 3 attempts:

- **5xx and connection errors:** retried with exponential backoff and full jitter (0.2 s doubling, at most 2 s).
- **429:** retried after its `Retry-After`, capped at 5 s.
- **Timeouts:** not retried, because the investigation's time budget matters more than one answer.
- **Other 4xx:** reported at once.

An unexpected body is `bad_response`. The routes the tools use are checked against `api/openapi/internal.v1.yaml`: each is a GET there, and every query parameter is declared.

## Metrics

| Metric | Meaning |
|---|---|
| `flowforge_ai_tool_calls_total{tool,outcome}` | `outcome` is `ok` or the error code. A name that is not a tool counts as `tool="unknown"`. |
| `flowforge_ai_tool_call_duration_seconds{tool}` | Including retries. |

## Tests

- `test_tools_client.py`: envelopes, headers, 4xx without retry, 5xx and connection retries, 429 backoff, timeouts, unexpected bodies, the path guard, and that the client has no method but `get`.
- `test_tools_guardrails.py`: delimiting and look-alike escapes (closing tags, case, whitespace, zero-width and fullwidth characters), the source label, bounds and markers, the allow-list, scrubbing (and what it leaves alone), and the three budgets.
- `test_tools_tools.py`:
  - each tool against a fake FlowForge, including the query and the investigation header
  - malformed ids and out-of-range windows refused without a request
  - the allow-list, budget exhaustion, and FlowForge failures as data
  - GET only, and the routes against the spec
  - scrubbed output, the injection line inside the block, truncation, the LangChain tools and metrics

## Limitations

- **Scrubbing matches known secret shapes.** An unusual secret in free text can pass; FlowForge's redaction (`FF_AI_READ_REDACT_PATTERNS`) is the first line.
- **Normalisation changes text.** NFKC folds compatibility characters (ligatures, fullwidth forms) in what the model sees; the stored data is unchanged.
- **The time budget starts when the `Budget` is created.** 06.05 creates one per investigation run.
- **No Prometheus tool yet.** ADR-016 allows the Prometheus HTTP API, but the pipeline and database tools cover the metrics the task lists through FlowForge's single egress.
- **The spec check covers paths, methods and query parameters**, not response schemas. The client accepts any `data` and ignores unknown envelope fields (00C §9).
