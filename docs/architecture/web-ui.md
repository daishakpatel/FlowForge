# Web dashboard

The FlowForge dashboard (`web/`, task 07.01) is a React 18 single-page app for operators: sign in with an API key, browse workflow definitions, start runs, and watch runs and their tasks change live. Task 07.02 added the run's task graph, attempts and logs, the run actions, and the Workers & Cluster and Market Data pages; 07.03 adds AI reports and approvals. How to use each page: [the dashboard guide](../guides/dashboard.md).

```bash
make web-install          # npm ci (Node 24, see docs/decisions/versions.md)
make web-dev              # http://127.0.0.1:5173; /api is proxied to FF_WEB_API_URL (default 127.0.0.1:8080)
make web-lint web-test    # eslint + prettier + strict tsc; Vitest (no network)
make web-build            # web/dist, with the bundle sizes
make web-api-check        # the generated API types match api/openapi/flowforge.v1.yaml
make failover-up web-e2e  # Playwright: sign in, start a run, see it succeed live (needs Docker)
```

On a machine where port 5432 is taken, start the stack with `FF_DEV_PG_PORT=55432 make failover-up`.

## Structure

| Path | What it holds |
|---|---|
| `src/api/schema.d.ts` | Types generated from `api/openapi/flowforge.v1.yaml` by `openapi-typescript` (`make web-api`). Never edited by hand; CI fails when it drifts. |
| `src/api/client.ts` | The thin fetch wrapper: every call the dashboard makes, typed from the generated schema, and `ApiError`. |
| `src/auth/` | The session store (`session.ts`), the login page and the `RequireAuth` route guard (`Login.tsx`). |
| `src/sse/` | The event-stream parser (`parse.ts`), the reconnecting stream (`stream.ts`) and the `useEventStream` hook. |
| `src/components/` | The signed-in layout and navigation, and the shared states: loading skeleton, empty state, error state, status badge. Since 07.02: `Dag/` (graph model, dagre layout, React Flow view), `LogViewer/` (paged log hook and a virtual list), `AttemptTimeline/`, `Charts/` (SVG stat tiles, bars and candles), `ConfirmDialog` and `Toasts`. Since 07.03: `EvidenceChip/`, `ReportSections/` and `ApprovalCard/`. |
| `src/pages/` | Definitions (list, detail, start-run dialog), runs (list), `RunDetail/` (the run page, its task panel and actions, and the dev-only state-diff view), `Cluster/`, `MarketData/`, `AI/` (the approval inbox and reports, and one report; 07.03) and settings. |
| `src/lib/report.ts` | The AI report as the dashboard reads it (07.03): a defensive reader of the untyped `Investigation.result`, and the evidence-ref parser that turns a ref into a dashboard link. |
| `src/App.tsx`, `src/main.tsx` | The route tree, and the entry point that wires the client to the session. |
| `e2e/` | The Playwright specs: the smoke flow (07.01), `dag`, `cluster` and `marketdata` (07.02), `incident-loop` (07.03), and their shared `helpers.ts`. |

`deploy/docker/Dockerfile.web` builds `web/dist` and serves it from unprivileged nginx, which proxies `/api` to the API (`FF_WEB_API_UPSTREAM`, default `http://api:8080`), so the browser stays on one origin and needs no CORS. The SSE path has proxy buffering off and a one-hour read timeout. The site sends a strict Content-Security-Policy (`default-src 'self'`).

## State model

- **Server state is TanStack Query's cache, and nothing else.** Pages read through `useQuery` with these keys: `['workflows', cursor]`, `['workflow', id]`, `['runs', filters, cursor]`, `['run', id]` and `['run', id, 'tasks']`, plus `['me', token]` after a reload. Since 07.02 also `['run', id, 'attempts', taskId]`, `['run', id, 'logs', attemptId]`, `['cluster']`, `['workers']` and `['marketdata', …]`; keeping attempts and logs under `['run', id]` means a run's events refresh them too. Events never patch the cache. They mark the queries they can affect as stale, and TanStack Query refetches the ones on screen. One code path loads data, whether or not the stream is up.
- **The session is the only client state**: a Zustand store with the API key and the key's identity (`/api/v1/me`). Ending it also clears the query cache, so the next key used in the tab starts with nothing cached.
- **Filters and paging state live where a user expects them.** The runs filters (status, definition name, created after and before) are in the URL, so a filtered view can be reloaded and shared. The cursor stack for Next and Previous is component state; the runs list remounts whenever its query changes (the form, the nav link, back and forward), so a filter change always starts again at page 1.
- Failed queries are retried twice, except 4xx responses, which would fail the same way again.

## Authentication and the key's storage

The login form checks the typed key with `GET /api/v1/me` (viewer, added by 07.01), which returns `{key_id, name, role}`.
- **401:** "not accepted".
- **403:** a service-role key (`worker`, `ai-readonly`); these can't use the dashboard.

On success, the key is kept **in memory and in `sessionStorage`**, never in `localStorage` or a cookie. Every request sends it as `Authorization: Bearer …`, and the event stream does the same, since it uses fetch instead of `EventSource`.

| Option | Survives reload | Shared across tabs | Read by injected script | Sent automatically (CSRF) |
|---|---|---|---|---|
| Memory only | no | no | yes | no |
| **`sessionStorage` + memory (chosen)** | yes, this tab only | no | yes | no |
| `localStorage` | yes | yes, until removed | yes | no |
| `HttpOnly` cookie | yes | yes | no | yes; needs CSRF protection and a server session |

The choice keeps a reload from signing the user out, and the key goes away when the tab closes. The remaining risk is cross-site scripting: any script running on the page can read the key. The dashboard limits that risk:
- it renders API and model text as plain text through React, never as HTML
- it loads no third-party scripts
- nginx sends `Content-Security-Policy: default-src 'self'`

A cookie session would remove the risk, but the API authenticates bearer API keys only (ADR-015). Signing out, or any 401 from the API, clears both copies and sends the user back to the login page, which then returns them to the page they were on.

The role decides what is shown: a viewer sees every page but no Start run action. The API still checks every call (`00E` §9), so the UI hides actions for clarity, not for security.

## Errors

Every failed call becomes an `ApiError` carrying the `00E` §4 envelope's `code`, `message`, `details` and `request_id`. If the body isn't the envelope, as with a proxy's 502, the code is taken from the HTTP status and the request id from `X-Request-ID`. An unreachable API is `NETWORK`.

The error state shows the message, the code and the request id, which the API's logs are searchable by, with a Retry button. Every route has a React Router error boundary, so a render error shows the same panel instead of a blank page.

## Live updates (`useEventStream`)

The layout keeps one `GET /api/v1/events/stream` open while a session exists.

- **Transport:** fetch with the `Authorization` header; the stream is parsed by `SSEParser`, which follows the WHATWG event-stream rules.
- **Resume:** each frame's `id` (the `workflow_events` id) is remembered. A reconnect sends `Last-Event-ID`, so the server replays what was missed.
- **Backoff:** after a drop or a failed attempt, the n-th retry waits `min(30 s, 1 s · 2^(n−1))`, jittered to between half and all of it. A stream that opened and then dropped starts again at the first step.
- **Duplicates:** delivery is at least once, so the last 1000 `event_id`s are remembered and repeats are dropped.
- **Invalidation:** `run.*` and `task.*` events mark `['runs']` stale. The run an event belongs to is `payload.run_id`, falling back to a `run_` `correlation_id` (inside a request, such as a worker report, `correlation_id` is the request id); its `['run', id]` queries go stale, which covers the run, its tasks, their attempts and logs. `worker.*` and `scheduler.*` events (cluster events, no run) mark `['cluster']` and `['workers']` stale instead. `approval.*` events (07.03) mark `['approvals']` and `['investigations']` stale as well as their run, and `approval.requested` shows a toast (once while it is on screen: one report with several proposals sends several events).
- **Gaps:** whenever the stream comes up with no event id to resume from (the first connect, or a drop before any event), the server starts at its newest event, so every active query is refetched once.
- **Fallback:** after 3 failures in a row the indicator reads "Live updates down: refreshing every 5 s". Every active query is then refetched every 5 s while reconnecting goes on in the background. Once the stream is back, polling stops and everything is refetched once, to cover the gap.
- **Reset:** the server has no `RESET` event today. If one arrives (`event: reset`), the client refetches everything, and coming back after polling is treated the same way.
- **401:** the stream stops and the session ends, because retrying a rejected key can't succeed.

The connection indicator in the header shows the state: Connecting, Live, Reconnecting, polling, or Offline.

## Run, cluster and market-data pages (07.02)

- **Task graph.** `buildDag` turns `GET /runs/{id}/tasks?include_superseded=true` into one node per task key. The node shows the newest instance no other instance supersedes (the head), and older instances are kept for the panel's instance picker. Edges come from the head's `depends_on`; one whose dependent does not run `on_success` is drawn dashed and labelled with its condition. dagre lays the graph out left to right, again only when its shape changes, so status updates move nothing. Past 500 tasks only the table is shown.
- **Task panel** (`?task=<key>` in the URL): facts, the attempts timeline (status, worker, fencing token, duration, error), the log viewer, and the input and result. Log lines and error messages are redacted when they are stored; inputs and results are shown as stored, and the panel says so.
- **Logs.** `useLogs` reads `GET /attempts/{id}/logs` page by page and keeps the lines in the query cache. While the attempt is RUNNING it polls every 2 s for lines after the last one held (there is no `task.log` event). The viewer is a fixed-row-height virtual list: a 50,000-line log renders about 40 rows. A line the API cut at 8 KiB carries a `truncated` badge.
- **Run actions** (operator and admin): pause, resume, retry failed tasks, cancel, and rerun one task from its panel. Each is offered only in the states the API accepts it, needs a confirmation (a reason for retry and rerun), sends a fresh `Idempotency-Key` per confirmation, and ends in a toast. The API's own checks decide; a 409 shows its code and request id in the dialog.
- **Workers & Cluster** reads `/cluster/status` and `/workers`, refetched on every `worker.*` or `scheduler.*` event and every 5 s, so a leader change shows within 5 s even without an event.
- **Market Data** reads the pipeline, freshness (stalest 10), symbols, one symbol's OHLCV and its quality, every 5 s unless paused. Each panel fails on its own; the pipeline's lag, counters and rates are each null while their source is down. Freshness is graded against the quality check's 5 min staleness limit (warning past half of it).
- **Bundle:** the run page is its own chunk (route-level `lazy`): React Flow and dagre add about 108 kB gzip to it. The first load was 99 kB gzip after 07.02; the AI pages (07.03) add about 6 kB to it (105 kB).

## AI reports and approvals (07.03)

- **Reports** come from `GET /api/v1/investigations[/{id}]`. `Investigation.result` is untyped in the API (it is the AI service's JSON), so `readReport` keeps only well-formed parts and never throws; a part it cannot read is left out rather than failing the page. Every model string is rendered as React text, never as HTML. A report page polls every 3 s while the investigation is `pending` or `running`, then stops: a finished report never changes.
- **Facts and hypotheses** look different on purpose: an observed fact (solid edge, *Observed*) was read from FlowForge; a hypothesis (dashed edge, italic, *Model hypothesis*) is the model's, with its confidence as a `<meter>`.
- **Evidence chips.** `parseRef` reads the §9 ref forms plus `kb:<doc>#<chunk>`; anything else is `unknown` and gets a warning instead of a link. A run, event, worker, definition, `ohlcv` or snapshot ref links straight to its page (`/cluster#worker-<id>`, `/market-data?symbol=&window=`). A task, attempt or log ref is resolved through `GET /api/v1/tasks/{id}` and `GET /api/v1/attempts/{id}` (added for this) to `/runs/<run>?task=<key>&instance=<task>&attempt=<id>&lines=<a>-<b>`, which opens that task instance's panel with the attempt selected, follow off, and the cited log line ids highlighted. A ref the report cites without having it in its own `evidence[]` is marked *not in the report's evidence*.
- **Approvals.** The inbox reads `GET /approvals?status=PENDING` (its count is the nav badge); the Decided tab reads every approval and hides the pending ones. An `ApprovalCard` previews the checks `internal/approvals/executor.go` makes, on current state (for `retry_task`: the run's status, the task's status and that it belongs to the run; whether a rerun replaced it is checked only when approved), and offers Approve and Reject only for an operator, while PENDING and unexpired, and only for the four action types the executor runs. Approve and reject show their result at once and then the server's answer; a 409 (another operator decided first) closes the dialog and says so, and every decision refetches the approvals and the run. A high-risk approval needs the action's name typed (`ConfirmDialog confirmText`).
- **Run page.** A FAILED or NEEDS_ATTENTION run, or one with a report, shows a banner linking its newest report; an operator can request a new investigation (`POST /api/v1/investigations`, a fresh `Idempotency-Key` per dialog), which opens the report page.

## Accessibility

Every form field has a label. Errors are announced (`role="alert"`) and linked to their field (`aria-describedby`). Loading states are a polite `role="status"`.

The start-run dialog is modal (`aria-modal`), focuses its input when it opens, closes on Escape, and returns focus to the button that opened it.

Run actions confirm in the same kind of dialog, and their results are announced in a polite live region (the toasts). The task graph has a twin: the task table below it lists the same tasks as buttons, the keyboard way to open a task. Every graph node shows its status as an icon and a word, conditional edges are dashed as well as labelled, and every chart has its numbers as text or a table view.

There is a skip link, the navigation is a labelled `<nav>`, and statuses are text as well as colour. Both colour schemes meet WCAG AA contrast. Motion stops under `prefers-reduced-motion`.

## Tests

- **Vitest:** the SSE parser and stream run against a fake event-stream server with fake timers: backoff, `Last-Event-ID`, duplicates, the polling fallback, reset and 401. The API client and the YAML view have their own tests. The component tests cover login, the 401 sign-out, role-based actions, start-run validation and the idempotency key, and the runs filters and paging.
- **Vitest, 07.02:** the graph model (one node per task, superseded instances grouped, conditional edges, layout order), the graph view, the log viewer (cursor paging, polling, truncation marks, filters, a 50,000-line virtual list), the run actions (role gating, the reason, the idempotency key, the toast), the task panel, the cluster page (quorum, Raft nodes, LOST workers) and the market-data page (every panel, a 503 in one panel, pause).
- **Playwright, 07.02:** `dag.spec` (a six-task run whose failing task retries, ends FAILED as the state-diff view confirms, then Retry failed tasks makes a new instance), `cluster.spec` (the leader shown, and with `FF_WEB_E2E_COMPOSE` the leader kill, shown within 5 s of the API, and a worker kill turning LOST) and `marketdata.spec` (with a processor and `FF_WEB_E2E_MD_PAUSE/RESUME`: lag and freshness move within 10 s). `FF_WEB_E2E_SCREENSHOTS=<dir>` saves the guide's screenshots.
- **Vitest, 07.03:** the report reader and ref parser (every ref form, malformed input), the evidence chips (each ref type's link, the task, attempt and log lookups, the warnings), the report sections (order, fact and hypothesis marking, an XSS payload rendered inert, missing evidence), the approval card (params, state check, expiry, approve, the high-risk typed confirmation, reject with a reason, 409, viewer and non-executable cases), and the pages (inbox tabs and nav count, report page, run banner and request, the cited attempt and log lines, the linked worker), with an axe check (no critical violations; contrast is not measurable in jsdom) on the AI and report pages.
- **Playwright, 07.03:** `incident-loop.spec` is the phase gate, run by `make test-e2e-ui` (`TestUIIncidentLoop`): the Go e2e harness starts FlowForge, the market-data pipeline with its processor paused and the AI service in mock mode, and the spec starts a `market-data-demo` run, waits for NEEDS_ATTENTION and the AI banner, reads the report, sees the request in the inbox, resumes the processor, approves the `retry_task` and waits for SUCCEEDED, saving screenshots at each step.
- **Playwright (`web/e2e/smoke.spec.ts`):** runs only with `FF_WEB_E2E_KEY` set, which `make web-e2e` sets to the dev Compose admin key. It creates a two-task workflow, signs in, starts a run from the dialog, and waits for SUCCEEDED on the run page, which never polls while the stream is live.
