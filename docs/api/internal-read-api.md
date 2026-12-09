# Internal read API (`/internal/v1`)

The AI service (`services/aiops`, tasks 06.04+) reads FlowForge's operational facts only through this API, never from a database. The API is read-only, bounded and redacted, and every fact it returns carries an evidence ref that the AI cites and the eval harness (06.07) resolves.

- **Code:** `internal/api/internalread` (evidence refs, redaction, log windows, the read-only transaction, the audit sampler) and `internal/api/rest/internal.go` (handlers and middleware).
- **Contract:** `api/openapi/internal.v1.yaml`. It is generated from `api/openapi/flowforge.v1.yaml`, which stays the source of truth. Edit that file, then run `go test ./api/openapi -update`; `make openapi-check` fails when the two drift apart.

## Access

- **Role:** a key of role `ai-readonly` is needed, and it is the only role allowed on these routes; `admin` is refused too. An `ai-readonly` key gets 403 on every `/api/v1` route.
- **Methods:** GET only. Any other method on an `/internal/v1` route gets 401 without a key, otherwise 403 `PERMISSION_DENIED` whatever the role (429 past the key's rate), and the request is audited as denied. `TestRBAC_AIReadonlyOnlyReads` walks every registered route with every method.
- **Getting a key:** create one with `flowforgectl api-keys create --role ai-readonly --name aiops`; the secret is printed once.
- **Compose:** Compose seeds a dev-only key through `FF_AI_BOOTSTRAP_KEY` and gives the same value to `ai-ops` as `AI_FLOWFORGE_TOKEN`. Override it with `FF_AI_READ_KEY`. The API refuses to start when `FF_AI_BOOTSTRAP_KEY` is set with `FF_ENV=prod`.
- **Rate limit:** `FF_AI_READ_RATE_LIMIT_RPS` requests per second per key (default 30, burst 2×). Beyond it the API returns `429 RATE_LIMITED` with `Retry-After`.
- **Investigation header:** send `X-FlowForge-Investigation-ID: <id>` (`[A-Za-z0-9._-]{1,64}`) so reads are audited per investigation (see Audit below).

## Routes

| Route | Returns | Source | Evidence ref |
|---|---|---|---|
| `GET /runs?status=&workflow=&since=&until=&limit=&cursor=` | runs, newest first | postgres | `run:<id>` each |
| `GET /runs/{run_id}` | the run, task counts and each current task's state | postgres | `run:<id>` |
| `GET /runs/{run_id}/tasks` | current task instances | postgres | `task:<id>` each |
| `GET /runs/{run_id}/events?limit=&cursor=` | the run's events, oldest first | postgres | `event:<run>:<id>` each |
| `GET /tasks/{task_id}/attempts` | attempts | postgres | `attempt:<id>` each |
| `GET /attempts/{attempt_id}/logs?tail=&cursor=&since=&limit=` | a window of the log (below) | postgres | `log:<attempt>:<first>-<last>` |
| `GET /workers` ; `/workers/{worker_id}` | workers, with `lease_alive` from the coordination store | postgres | `worker:<id>` |
| `GET /cluster/status` | scheduler leader and epoch, Raft health, live workers | coordination | `snapshot:cluster` |
| `GET /kafka/lag` ; `/marketdata/lag` | consumer-group lag | kafka | `snapshot:lag` |
| `GET /db/health` | `latency_ms` of a read-only `SELECT 1`, connection-pool statistics | postgres | `snapshot:db` |
| `GET /definitions/{name}` | the latest version of a workflow definition | postgres | `definition:<definition_id>` |
| `GET /marketdata/ohlcv?symbol=&window=&from=&to=&limit=&cursor=` | OHLCV windows (at most 200 rows over 24 h) | timescaledb | `ohlcv:<SYM>:<1m\|5m>:<first>-<last>` |
| `GET /marketdata/symbols` ; `/freshness?top=` ; `/pipeline` | as on `/api/v1` ([market data](marketdata.md)), with tighter limits | timescaledb / stream | `snapshot:<name>` |
| `GET /evidence/{ref}` | the record a ref names | the record's | the ref |

All paths are under `/internal/v1`. A source that is down gives `503 UNAVAILABLE` with `Retry-After`.

## Responses

A single fact is `{data, evidence_ref, source, fetched_at}`, and also carries the header `X-FlowForge-Evidence-Ref`. A list is `{items: [{evidence_ref, data}], next_cursor, source, fetched_at}`. Every response is sent with `Cache-Control: no-store`.

- **Redaction:** every string in `data` (not the envelope: refs, cursors and `fetched_at` stay intact) is redacted before it is sent: API keys, bearer tokens, DSN passwords and `key=value` secrets. So is any value under a key matching `password|passwd|secret|token|api_key|authorization|dsn`. `FF_AI_READ_REDACT_PATTERNS` adds more RE2 patterns, separated by whitespace (write `\s` for a space); an invalid pattern stops the API at startup. Masked text reads `***`.
- **Read-only database access:** handlers read in a `READ ONLY` transaction with `statement_timeout` 2 s, so a write fails (SQLSTATE 25006) and a slow query is cancelled, which answers `503 UNAVAILABLE` with `Retry-After`.
- **Logs:**
  - **Windows:** `?tail=N` gives the last N lines; `?cursor=` continues after the previous page (not combined with `tail`); `?since=` gives lines at or after an RFC 3339 time.
  - **Limits:** a page holds `?limit=` lines (default 100) and at most 500 lines and 64 KiB of line JSON; a single line over 64 KiB comes alone, so paging never stalls. When there is more, the page has `truncated: true` and a `next_cursor`.
  - **Offsets:** lines carry 1-based per-attempt `offset`s, which the `log:` ref cites.

## Evidence refs

A ref is a stable citation: `kind:id[:…]`. Pass it, URL-escaped, to `GET /internal/v1/evidence/{ref}` to get the record back as a fact with that same ref.

- **Kinds:** `run`, `task`, `attempt`, `worker`, `definition`, `event`, `log`, `ohlcv` and `snapshot`. The `log` ref allows at most 500 lines; the `ohlcv` ref, at most 24 h.
- **Snapshots are live:** `snapshot:` refs (cluster, db, lag, freshness, pipeline, symbols) resolve to the current view, not the one first cited (`snapshot:freshness` to the 20 stalest symbols, the most `?top=` returns). Cite them together with `fetched_at`. A `log:` ref resolves to all its lines, without the 64 KiB page bound.
- **Errors:** an unknown kind, a malformed ref, a missing record or a range beyond the bounds is 404.

## Audit

- **`AI_READ` rows:** one `audit_log` row with `action = 'AI_READ'` and `resource_type = 'investigation'` is written for each (key, investigation) pair, at its first read. Without the header, that means one row per key.
- **Sampler:** pairs are remembered in memory, at most 10000, and the memory is cleared when full. A restart or a full sampler audits a pair again.
- **Other records:** every read is logged at debug with route, status, key and investigation. Denied requests get their usual per-request audit row.

## Limitations

- **Unpaged lists:** a run's tasks and a task's attempts are returned whole. They are bounded by the workflow's size limits and its maximum attempts, not by a page size.
- **Log reads:** a window is cut from at most the first 2000 lines of an attempt, twice what a worker stores (1000 lines and a marker, 03.01); the cap only guards against a runaway table.
- **Scope of the limits:** the `AI_READ` sampler and the rate-limit buckets are per API instance.
