# Web dashboard

The FlowForge dashboard (`web/`, task 07.01) is a React 18 single-page app for operators: sign in with an API key, browse workflow definitions, start runs, and watch runs and their tasks change live. Later tasks add the DAG view, logs, the cluster and market-data panels (07.02), and AI reports and approvals (07.03).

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
| `src/components/` | The signed-in layout and navigation, and the shared states: loading skeleton, empty state, error state, status badge. |
| `src/pages/` | Definitions (list, detail, start-run dialog), runs (list, detail), settings and the placeholders. |
| `src/App.tsx`, `src/main.tsx` | The route tree, and the entry point that wires the client to the session. |
| `e2e/` | The Playwright smoke flow. |

`deploy/docker/Dockerfile.web` builds `web/dist` and serves it from unprivileged nginx, which proxies `/api` to the API (`FF_WEB_API_UPSTREAM`, default `http://api:8080`), so the browser stays on one origin and needs no CORS. The SSE path has proxy buffering off and a one-hour read timeout. The site sends a strict Content-Security-Policy (`default-src 'self'`).

## State model

- **Server state is TanStack Query's cache, and nothing else.** Pages read through `useQuery` with these keys: `['workflows', cursor]`, `['workflow', id]`, `['runs', filters, cursor]`, `['run', id]` and `['run', id, 'tasks']`, plus `['me', token]` after a reload. Events never patch the cache. They mark the queries they can affect as stale, and TanStack Query refetches the ones on screen. One code path loads data, whether or not the stream is up.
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
- **Invalidation:** `run.*` and `task.*` events mark `['runs']` stale. The run an event belongs to is `payload.run_id`, falling back to a `run_` `correlation_id` (inside a request, such as a worker report, `correlation_id` is the request id); its `['run', id]` queries go stale, which covers the run and its tasks.
- **Gaps:** whenever the stream comes up with no event id to resume from (the first connect, or a drop before any event), the server starts at its newest event, so every active query is refetched once.
- **Fallback:** after 3 failures in a row the indicator reads "Live updates down: refreshing every 5 s". Every active query is then refetched every 5 s while reconnecting goes on in the background. Once the stream is back, polling stops and everything is refetched once, to cover the gap.
- **Reset:** the server has no `RESET` event today. If one arrives (`event: reset`), the client refetches everything, and coming back after polling is treated the same way.
- **401:** the stream stops and the session ends, because retrying a rejected key can't succeed.

The connection indicator in the header shows the state: Connecting, Live, Reconnecting, polling, or Offline.

## Accessibility

Every form field has a label. Errors are announced (`role="alert"`) and linked to their field (`aria-describedby`). Loading states are a polite `role="status"`.

The start-run dialog is modal (`aria-modal`), focuses its input when it opens, closes on Escape, and returns focus to the button that opened it.

There is a skip link, the navigation is a labelled `<nav>`, and statuses are text as well as colour. Both colour schemes meet WCAG AA contrast. Motion stops under `prefers-reduced-motion`.

## Tests

- **Vitest:** the SSE parser and stream run against a fake event-stream server with fake timers: backoff, `Last-Event-ID`, duplicates, the polling fallback, reset and 401. The API client and the YAML view have their own tests. The component tests cover login, the 401 sign-out, role-based actions, start-run validation and the idempotency key, and the runs filters and paging.
- **Playwright (`web/e2e/smoke.spec.ts`):** runs only with `FF_WEB_E2E_KEY` set, which `make web-e2e` sets to the dev Compose admin key. It creates a two-task workflow, signs in, starts a run from the dialog, and waits for SUCCEEDED on the run page, which never polls while the stream is live.
