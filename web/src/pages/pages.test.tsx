import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createMemoryRouter, RouterProvider } from "react-router";
import { configureApi, type Me } from "../api/client";
import { routes } from "../App";
import { STORAGE_KEY, sessionApi, useSession } from "../auth/session";
import { attempt, task } from "../test/fixtures";
import { must } from "../test/must";

type Handler = (url: URL, init: RequestInit) => Response | Promise<Response>;

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
const envelope = (status: number, code: string, requestId: string) =>
  json(status, { error: { code, message: `${code} message`, details: [], request_id: requestId } });

const ME: Me = { key_id: "key_1", name: "alice", role: "operator" };
const WF = {
  id: "wf_1",
  name: "demo",
  version: 3,
  created_by: "key_1",
  created_at: "2026-12-01T10:00:00Z",
  definition: {
    name: "demo",
    tasks: [
      { id: "a", type: "NOOP" },
      { id: "b", type: "NOOP", depends_on: ["a"] },
    ],
  },
};
const RUN = {
  id: "run_1",
  definition_id: "wf_1",
  status: "RUNNING",
  input: {},
  cancel_requested: false,
  created_by: "key_1",
  created_at: "2026-12-01T10:00:00Z",
  version: 1,
};

/** fakeApi answers by "METHOD /path", records every call, and holds the event stream open. */
function fakeApi(routes: Record<string, Handler>) {
  const calls: { method: string; url: URL; init: RequestInit }[] = [];
  const fetch = vi.fn((input: RequestInfo | URL, init: RequestInit = {}) => {
    const url = new URL(String(input), "http://localhost");
    const method = init.method ?? "GET";
    if (url.pathname === "/api/v1/events/stream") {
      return new Promise<Response>((_, reject) =>
        init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))),
      );
    }
    calls.push({ method, url, init });
    const h = routes[`${method} ${url.pathname}`];
    return Promise.resolve(h ? h(url, init) : envelope(404, "NOT_FOUND", "req_404"));
  });
  vi.stubGlobal("fetch", fetch);
  return calls;
}

function renderAt(path: string) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const router = createMemoryRouter(routes, { initialEntries: [path] });
  render(
    <QueryClientProvider client={qc}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  return router;
}

function signedIn(me = ME) {
  sessionStorage.setItem(STORAGE_KEY, "ff_key");
  useSession.setState({ token: "ff_key", me });
}

beforeEach(() => {
  configureApi(sessionApi);
  useSession.setState({ token: null, me: null });
});
afterEach(() => vi.unstubAllGlobals());

describe("login", () => {
  it("sends a signed-out user to login, checks the key with /me and keeps it in session storage only", async () => {
    const calls = fakeApi({
      "GET /api/v1/me": () => json(200, ME),
      "GET /api/v1/runs": () => json(200, { items: [], next_cursor: null }),
    });
    const router = renderAt("/runs");
    const input = await screen.findByLabelText("API key");
    await userEvent.type(input, "ff_typed");
    await userEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect(await screen.findByRole("heading", { name: "Runs" })).toBeInTheDocument();
    expect(router.state.location.pathname).toBe("/runs");
    const me = must(
      calls.find((c) => c.url.pathname === "/api/v1/me"),
      "/me call",
    );
    expect(new Headers(me.init.headers).get("Authorization")).toBe("Bearer ff_typed");
    expect(sessionStorage.getItem(STORAGE_KEY)).toBe("ff_typed");
    expect(localStorage.length).toBe(0);
  });

  it("rejects a key the API refuses, and a service-role key, without storing either", async () => {
    let status = 401;
    fakeApi({
      "GET /api/v1/me": () => envelope(status, status === 401 ? "UNAUTHENTICATED" : "PERMISSION_DENIED", "r"),
    });
    renderAt("/login");
    const input = await screen.findByLabelText("API key");
    await userEvent.type(input, "ff_bad");
    await userEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("That key was not accepted.");
    status = 403;
    await userEvent.click(screen.getByRole("button", { name: "Sign in" }));
    await waitFor(() => expect(screen.getByRole("alert")).toHaveTextContent("service role"));
    expect(sessionStorage.getItem(STORAGE_KEY)).toBeNull();
  });

  it("signs out and returns to login when the API answers 401", async () => {
    signedIn();
    fakeApi({ "GET /api/v1/runs": () => envelope(401, "UNAUTHENTICATED", "req_401") });
    const router = renderAt("/runs");
    expect(await screen.findByLabelText("API key")).toBeInTheDocument();
    expect(router.state.location.pathname).toBe("/login");
    expect(sessionStorage.getItem(STORAGE_KEY)).toBeNull();
  });

  it("after a reload, loads the key's identity from /me before showing the page", async () => {
    sessionStorage.setItem(STORAGE_KEY, "ff_key");
    useSession.setState({ token: "ff_key", me: null });
    fakeApi({
      "GET /api/v1/me": () => json(200, { ...ME, role: "viewer" }),
      "GET /api/v1/runs": () => json(200, { items: [], next_cursor: null }),
    });
    renderAt("/runs");
    expect(await screen.findByRole("heading", { name: "Runs" })).toBeInTheDocument();
    expect(screen.getByRole("banner")).toHaveTextContent("viewer");
  });
});

describe("navigation and roles", () => {
  it("shows every section in the navigation", async () => {
    signedIn();
    fakeApi({ "GET /api/v1/runs": () => json(200, { items: [], next_cursor: null }) });
    renderAt("/runs");
    const nav = await screen.findByRole("navigation", { name: "Main" });
    expect(
      within(nav)
        .getAllByRole("link")
        .map((a) => a.textContent),
    ).toEqual(["Runs", "Definitions", "Workers & Cluster", "Market Data", "AI", "Settings"]);
  });

  it("hides Start run from a viewer", async () => {
    fakeApi({ "GET /api/v1/workflows/wf_1": () => json(200, WF) });
    signedIn({ ...ME, role: "viewer" });
    renderAt("/definitions/wf_1");
    expect(await screen.findByRole("heading", { name: /demo/ })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Start run" })).toBeNull();
  });

  it("shows the definition as YAML and its tasks with their dependencies", async () => {
    fakeApi({ "GET /api/v1/workflows/wf_1": () => json(200, WF) });
    signedIn();
    renderAt("/definitions/wf_1");
    expect(await screen.findByLabelText("Definition as YAML")).toHaveTextContent('name: "demo"');
    const rowB = must(screen.getByRole("cell", { name: "b" }).closest("tr"), "row");
    expect(
      within(rowB)
        .getAllByRole("cell")
        .map((c) => c.textContent),
    ).toEqual(["b", "NOOP", "a"]);
  });

  it("shows an API error's code and request id with a retry", async () => {
    signedIn();
    let fail = true;
    fakeApi({
      "GET /api/v1/workflows": () =>
        fail ? envelope(503, "UNAVAILABLE", "req_503") : json(200, { items: [WF], next_cursor: null }),
    });
    renderAt("/definitions");
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("UNAVAILABLE");
    expect(alert).toHaveTextContent("req_503");
    fail = false;
    await userEvent.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("link", { name: "demo" })).toBeInTheDocument();
  });
});

describe("start run", () => {
  it("refuses input that is not a JSON object and sends nothing", async () => {
    signedIn();
    const calls = fakeApi({ "GET /api/v1/workflows/wf_1": () => json(200, WF) });
    renderAt("/definitions/wf_1");
    await userEvent.click(await screen.findByRole("button", { name: "Start run" }));
    const dialog = screen.getByRole("dialog");
    const input = within(dialog).getByLabelText("Run input (JSON object)");
    expect(input).toHaveFocus();
    await userEvent.clear(input);
    await userEvent.type(input, "{{not json");
    await userEvent.click(within(dialog).getByRole("button", { name: "Start run" }));
    expect(within(dialog).getByRole("alert")).toHaveTextContent("not valid JSON");
    await userEvent.clear(input);
    await userEvent.type(input, "[[1]");
    await userEvent.click(within(dialog).getByRole("button", { name: "Start run" }));
    expect(within(dialog).getByRole("alert")).toHaveTextContent("must be a JSON object");
    expect(calls.some((c) => c.method === "POST")).toBe(false);
  });

  it("starts a run with an idempotency key and opens it", async () => {
    signedIn();
    const calls = fakeApi({
      "GET /api/v1/workflows/wf_1": () => json(200, WF),
      "POST /api/v1/workflows/wf_1/runs": () => json(201, RUN),
      "GET /api/v1/runs/run_1": () => json(200, RUN),
      "GET /api/v1/runs/run_1/tasks": () => json(200, { items: [], next_cursor: null }),
    });
    const router = renderAt("/definitions/wf_1");
    await userEvent.click(await screen.findByRole("button", { name: "Start run" }));
    const input = screen.getByLabelText("Run input (JSON object)");
    await userEvent.clear(input);
    await userEvent.type(input, '{{"day":"2026-12-01"}');
    await userEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Start run" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/runs/run_1"));
    const post = must(
      calls.find((c) => c.method === "POST"),
      "POST",
    );
    expect(new Headers(post.init.headers).get("Idempotency-Key")).toMatch(/^[0-9a-f-]{36}$/);
    expect(JSON.parse(String(post.init.body))).toEqual({ input: { day: "2026-12-01" } });
  });
});

describe("runs", () => {
  it("filters by status and definition through the URL and the API query", async () => {
    signedIn();
    const calls = fakeApi({
      "GET /api/v1/runs": (url) =>
        json(200, { items: url.searchParams.get("status") === "FAILED" ? [] : [RUN], next_cursor: null }),
    });
    const router = renderAt("/runs");
    expect(await screen.findByRole("link", { name: "run_1" })).toBeInTheDocument();
    await userEvent.selectOptions(screen.getByLabelText("Status"), "FAILED");
    await userEvent.type(screen.getByLabelText("Definition name"), "demo");
    await userEvent.click(screen.getByRole("button", { name: "Apply" }));
    expect(await screen.findByText("No runs match these filters.")).toBeInTheDocument();
    expect(router.state.location.search).toBe("?status=FAILED&workflow=demo");
    const last = must(calls.filter((c) => c.url.pathname === "/api/v1/runs").at(-1), "runs call");
    expect(last.url.searchParams.get("status")).toBe("FAILED");
    expect(last.url.searchParams.get("workflow")).toBe("demo");
  });

  it("pages forward with the cursor and back again", async () => {
    signedIn();
    const calls = fakeApi({
      "GET /api/v1/runs": (url) =>
        url.searchParams.get("cursor") === "c2"
          ? json(200, { items: [{ ...RUN, id: "run_2" }], next_cursor: null })
          : json(200, { items: [RUN], next_cursor: "c2" }),
    });
    renderAt("/runs");
    await userEvent.click(await screen.findByRole("button", { name: "Next" }));
    expect(await screen.findByRole("link", { name: "run_2" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Next" })).toBeDisabled();
    await userEvent.click(screen.getByRole("button", { name: "Previous" }));
    expect(await screen.findByRole("link", { name: "run_1" })).toBeInTheDocument();
    expect(calls.some((c) => c.url.searchParams.get("cursor") === "c2")).toBe(true);
  });

  it("starts again from the first page when the filters change outside the form", async () => {
    signedIn();
    const calls = fakeApi({
      "GET /api/v1/runs": (url) =>
        url.searchParams.get("cursor") === "c2"
          ? json(200, { items: [{ ...RUN, id: "run_2" }], next_cursor: null })
          : json(200, { items: [RUN], next_cursor: "c2" }),
    });
    renderAt("/runs?status=FAILED");
    await userEvent.click(await screen.findByRole("button", { name: "Next" }));
    expect(await screen.findByText("Page 2")).toBeInTheDocument();
    await userEvent.click(
      within(screen.getByRole("navigation", { name: "Main" })).getByRole("link", { name: "Runs" }),
    );
    expect(await screen.findByText("Page 1")).toBeInTheDocument();
    const last = must(calls.filter((c) => c.url.pathname === "/api/v1/runs").at(-1), "runs call");
    expect(last.url.searchParams.get("status")).toBeNull();
    expect(last.url.searchParams.get("cursor")).toBeNull();
  });

  it("shows a run's summary and its tasks", async () => {
    signedIn();
    fakeApi({
      "GET /api/v1/runs/run_1": () => json(200, RUN),
      "GET /api/v1/runs/run_1/tasks": () =>
        json(200, {
          items: [
            {
              id: "task_1",
              run_id: "run_1",
              task_key: "fetch",
              task_type: "HTTP",
              queue: "default",
              status: "SUCCEEDED",
              depends_on: [],
              attempt_count: 2,
              created_at: "2026-12-01T10:00:00Z",
              updated_at: "2026-12-01T10:01:00Z",
            },
          ],
          next_cursor: null,
        }),
    });
    renderAt("/runs/run_1");
    expect(await screen.findByRole("cell", { name: "fetch" })).toBeInTheDocument();
    expect(screen.getByText("RUNNING")).toBeInTheDocument();
    expect(screen.getByText("SUCCEEDED")).toBeInTheDocument();
  });
});

const CLUSTER = {
  coordination: "raft",
  scheduler: { leader_id: "scheduler-2", epoch: 7, since: "2026-12-01T10:00:00Z", fenced_epoch: 7 },
  raft: {
    available: true,
    leader_id: 1,
    term: 3,
    commit_index: 120,
    nodes: [
      { id: 1, addr: "raft-1:7001", reachable: true, match_index: 120, lag: 0 },
      { id: 2, addr: "raft-2:7001", reachable: true, match_index: 118, lag: 2 },
      { id: 3, addr: "raft-3:7001", reachable: false, match_index: 90, lag: 30 },
    ],
  },
  workers: { alive: 1 },
  fetched_at: "2026-12-01T10:05:00Z",
};
const WORKER = (id: string, status: string) => ({
  worker_id: id,
  status,
  capacity: 4,
  active_tasks: status === "ACTIVE" ? 2 : 0,
  task_types: ["NOOP"],
  queues: ["default"],
  version: "1.0.0",
  first_seen_at: "2026-12-01T09:00:00Z",
  last_seen_at: "2026-12-01T10:04:00Z",
});

describe("workers and cluster", () => {
  it("shows the scheduler leader, the Raft nodes with their lag, and each worker's status", async () => {
    signedIn();
    fakeApi({
      "GET /api/v1/cluster/status": () => json(200, CLUSTER),
      "GET /api/v1/workers": () =>
        json(200, { items: [WORKER("worker-1", "ACTIVE"), WORKER("worker-2", "LOST")], next_cursor: null }),
    });
    renderAt("/cluster");
    expect(await screen.findByText("scheduler-2")).toBeInTheDocument();
    expect(screen.getByRole("status", { name: "Quorum" })).toHaveTextContent("2 of 3 Raft nodes reachable");
    const nodes = screen.getByRole("table", { name: "Raft nodes" });
    expect(within(nodes).getByText("raft-3:7001").closest("tr")).toHaveTextContent("unreachable");
    expect(within(nodes).getByText("raft-1:7001").closest("tr")).toHaveTextContent("leader");
    const workers = await screen.findByRole("table", { name: "Workers" });
    expect(within(workers).getByText("worker-2").closest("tr")).toHaveTextContent("LOST");
  });

  it("warns when the KV has no quorum", async () => {
    signedIn();
    fakeApi({
      "GET /api/v1/cluster/status": () =>
        json(200, { ...CLUSTER, raft: { ...CLUSTER.raft, available: false, leader_id: null } }),
      "GET /api/v1/workers": () => json(200, { items: [], next_cursor: null }),
    });
    renderAt("/cluster");
    expect(await screen.findByRole("status", { name: "Quorum" })).toHaveTextContent("No quorum");
  });

  it("says local coordination has no Raft", async () => {
    signedIn();
    fakeApi({
      "GET /api/v1/cluster/status": () => json(200, { ...CLUSTER, coordination: "local", raft: null }),
      "GET /api/v1/workers": () => json(200, { items: [], next_cursor: null }),
    });
    renderAt("/cluster");
    expect(await screen.findByText(/local coordination/)).toBeInTheDocument();
  });
});

const PIPELINE = {
  lag: {
    group: "md-processor",
    topic: "market.ticks",
    total: 1500,
    partitions: [
      { partition: 0, end_offset: 2000, committed_offset: 1000, lag: 1000 },
      { partition: 1, end_offset: 900, committed_offset: 400, lag: 500 },
    ],
    fetched_at: "2026-12-01T10:05:00Z",
  },
  stats: {
    inserted: 50000,
    duplicates: 12,
    dlq: 3,
    late_recompute: 4,
    late_dlq: 1,
    batch_failures: 0,
    queued_batches: 2,
    backpressure: true,
    db_write: { count: 10, sum: 0.5, buckets: null },
  },
  rates: { interval_seconds: 15, inserted_per_second: 250.5, duplicates_per_second: 0, dlq_per_second: 0.1 },
  db_write_p95_seconds: 0.04,
  fetched_at: "2026-12-01T10:05:00Z",
};
const FRESHNESS = {
  latest_event_time: "2026-12-01T10:04:00Z",
  freshness_seconds: 240,
  symbol_count: 2,
  symbols: [
    { symbol: "ACME", latest_event_time: "2026-12-01T10:04:00Z", freshness_seconds: 240 },
    { symbol: "BOLT", latest_event_time: "2026-12-01T10:04:50Z", freshness_seconds: 10 },
  ],
  fetched_at: "2026-12-01T10:05:00Z",
};
const WINDOW = (i: number) => ({
  symbol: "ACME",
  window_size: "1m",
  window_start: `2026-12-01T10:0${i}:00Z`,
  open: "10.00",
  high: "11.50",
  low: "9.75",
  close: i % 2 ? "10.50" : "9.90",
  volume: "100",
  vwap: "10.20",
  event_count: 12,
  moving_avg: null,
  volatility: null,
  anomaly: false,
  status: "final",
  version: 1,
});

describe("market data", () => {
  function marketApi(
    pipeline: () => Response = () => json(200, PIPELINE),
    ohlcv: Handler = () => json(200, { items: [WINDOW(1), WINDOW(2)], next_cursor: null }),
  ) {
    return fakeApi({
      "GET /api/v1/marketdata/pipeline": pipeline,
      "GET /api/v1/marketdata/freshness": () => json(200, FRESHNESS),
      "GET /api/v1/marketdata/symbols": () =>
        json(200, {
          items: [
            { symbol: "ACME", latest_window_start: "2026-12-01T10:04:00Z" },
            { symbol: "BOLT", latest_window_start: "2026-12-01T10:04:00Z" },
          ],
          next_cursor: null,
        }),
      "GET /api/v1/marketdata/ohlcv": ohlcv,
      "GET /api/v1/marketdata/quality": () =>
        json(200, {
          passed: false,
          expected_windows: 60,
          present_windows: 58,
          completeness: 0.967,
          findings: [
            {
              kind: "gap",
              severity: "warning",
              symbol: "ACME",
              message: "2 windows missing",
              value: 2,
              threshold: 0,
            },
          ],
        }),
    });
  }

  it("shows lag per partition, freshness, counters, backpressure, the chart and quality", async () => {
    signedIn();
    const calls = marketApi();
    renderAt("/market-data");
    const lag = await screen.findByRole("list", { name: "Consumer lag per partition" });
    expect(within(lag).getByText("1,000")).toBeInTheDocument();
    expect(screen.getByText("Backpressure")).toBeInTheDocument();
    expect(
      await screen.findByRole("list", { name: "Freshness per symbol, stalest first" }),
    ).toHaveTextContent("ACME");
    expect(await screen.findByRole("img", { name: /ACME 1m/ })).toBeInTheDocument();
    expect(await screen.findByText(/2 windows missing/)).toBeInTheDocument();
    const ohlcv = must(
      calls.find((c) => c.url.pathname === "/api/v1/marketdata/ohlcv"),
      "ohlcv call",
    );
    expect(ohlcv.url.searchParams.get("symbol")).toBe("ACME");
  });

  it("follows next_cursor, so a range longer than one page still ends at the newest window", async () => {
    signedIn();
    const calls = marketApi(undefined, (url) =>
      url.searchParams.get("cursor") === "page2"
        ? json(200, { items: [WINDOW(3)], next_cursor: null })
        : json(200, { items: [WINDOW(1), WINDOW(2)], next_cursor: "page2" }),
    );
    renderAt("/market-data");
    expect(await screen.findByRole("img", { name: /ACME 1m OHLCV, 3 windows/ })).toBeInTheDocument();
    const pages = calls.filter((c) => c.url.pathname === "/api/v1/marketdata/ohlcv");
    expect(pages.map((c) => c.url.searchParams.get("cursor"))).toEqual([null, "page2"]);
  });

  it("keeps the other panels when the pipeline source answers 503", async () => {
    signedIn();
    marketApi(() => envelope(503, "UNAVAILABLE", "req_md"));
    renderAt("/market-data");
    expect(await screen.findByText(/req_md/)).toBeInTheDocument();
    expect(
      await screen.findByRole("list", { name: "Freshness per symbol, stalest first" }),
    ).toBeInTheDocument();
  });

  it("offers a pause for the 5 s refresh", async () => {
    signedIn();
    marketApi();
    renderAt("/market-data");
    await userEvent.click(await screen.findByRole("button", { name: "Pause refresh" }));
    expect(screen.getByRole("button", { name: "Resume refresh" })).toBeInTheDocument();
  });
});

describe("run detail", () => {
  const FAILED_RUN = { ...RUN, status: "FAILED" };
  const tasksOf =
    (...items: unknown[]) =>
    () =>
      json(200, { items, next_cursor: null });

  it("offers an operator the actions the run's state allows, confirmed with a reason and an idempotency key", async () => {
    signedIn();
    const calls = fakeApi({
      "GET /api/v1/runs/run_1": () => json(200, FAILED_RUN),
      "GET /api/v1/runs/run_1/tasks": tasksOf(
        task({ task_key: "alert", status: "FAILED", attempt_count: 1 }),
      ),
      "POST /api/v1/runs/run_1/retry": () =>
        json(200, { run: { ...RUN, status: "RUNNING" }, rerun_task_ids: [] }),
    });
    renderAt("/runs/run_1");
    await userEvent.click(await screen.findByRole("button", { name: "Retry failed tasks" }));
    expect(screen.queryByRole("button", { name: "Pause" })).not.toBeInTheDocument();
    const dialog = screen.getByRole("dialog", { name: "Retry failed tasks?" });
    const confirm = within(dialog).getByRole("button", { name: "Retry failed tasks" });
    expect(confirm).toBeDisabled(); // a reason is required
    await userEvent.type(within(dialog).getByLabelText("Reason"), "upstream fixed");
    await userEvent.click(confirm);
    expect(await screen.findByText("Failed tasks are running again.")).toBeInTheDocument();
    const retry = must(
      calls.find((c) => c.url.pathname === "/api/v1/runs/run_1/retry"),
      "retry call",
    );
    expect(new Headers(retry.init.headers).get("Idempotency-Key")).toMatch(/^[0-9a-f-]{36}$/);
    expect(JSON.parse(String(retry.init.body))).toEqual({ reason: "upstream fixed" });
  });

  it("shows a viewer no run actions", async () => {
    signedIn({ ...ME, role: "viewer" });
    fakeApi({
      "GET /api/v1/runs/run_1": () => json(200, RUN),
      "GET /api/v1/runs/run_1/tasks": tasksOf(task({ task_key: "fetch", status: "RUNNING" })),
    });
    renderAt("/runs/run_1");
    expect(await screen.findByRole("cell", { name: "fetch" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Cancel run" })).not.toBeInTheDocument();
  });

  it("opens a task's panel with its attempts, fencing tokens and log, and keeps it in the URL", async () => {
    signedIn();
    fakeApi({
      "GET /api/v1/runs/run_1": () => json(200, RUN),
      "GET /api/v1/runs/run_1/tasks": tasksOf(
        task({ task_key: "fetch", status: "RUNNING", attempt_count: 2 }),
      ),
      "GET /api/v1/tasks/task_fetch/attempts": () =>
        json(200, {
          items: [
            attempt({
              attempt_number: 1,
              status: "FAILED",
              worker_id: "worker-1",
              fencing_token: 41,
              error_code: "HTTP_502",
              finished_at: "2026-12-01T10:00:05Z",
            }),
            attempt({ attempt_number: 2, status: "RUNNING", worker_id: "worker-2", fencing_token: 42 }),
          ],
          next_cursor: null,
        }),
      "GET /api/v1/attempts/att_2/logs": () =>
        json(200, {
          items: [
            {
              id: 1,
              attempt_id: "att_2",
              ts: "2026-12-01T10:00:06Z",
              level: "INFO",
              message: "fetching page 3",
            },
          ],
          next_cursor: null,
        }),
    });
    const router = renderAt("/runs/run_1");
    await userEvent.click(await screen.findByRole("button", { name: "fetch" }));
    const panel = await screen.findByRole("complementary", { name: "Task fetch" });
    expect(router.state.location.search).toBe("?task=fetch");
    expect(await within(panel).findByText("HTTP_502")).toBeInTheDocument();
    expect(within(panel).getByText("41")).toBeInTheDocument();
    expect(within(panel).getByText("worker-2")).toBeInTheDocument();
    expect(await within(panel).findByText("fetching page 3")).toBeInTheDocument();
  });

  it("after a rerun, the open panel follows the task's new instance", async () => {
    signedIn();
    const old = task({ task_key: "fetch", id: "task_old", status: "FAILED", attempt_count: 1 });
    let rerun = false;
    fakeApi({
      "GET /api/v1/runs/run_1": () => json(200, rerun ? RUN : { ...RUN, status: "FAILED" }),
      "GET /api/v1/runs/run_1/tasks": () =>
        json(200, {
          items: rerun
            ? [
                old,
                task({
                  task_key: "fetch",
                  id: "task_new",
                  status: "RUNNING",
                  supersedes_task_id: "task_old",
                }),
              ]
            : [old],
          next_cursor: null,
        }),
      "GET /api/v1/tasks/task_old/attempts": () => json(200, { items: [], next_cursor: null }),
      "GET /api/v1/tasks/task_new/attempts": () => json(200, { items: [], next_cursor: null }),
      "POST /api/v1/runs/run_1/rerun": () => {
        rerun = true;
        return json(200, { run: RUN, rerun_task_ids: ["task_new"] });
      },
    });
    renderAt("/runs/run_1?task=fetch");
    const panel = await screen.findByRole("complementary", { name: "Task fetch" });
    await userEvent.click(await within(panel).findByRole("button", { name: "Rerun this task" }));
    const dialog = screen.getByRole("dialog");
    await userEvent.type(within(dialog).getByLabelText("Reason"), "flaky upstream");
    await userEvent.click(within(dialog).getByRole("button", { name: "Rerun" }));
    await waitFor(() => expect(within(panel).getByText("RUNNING")).toBeInTheDocument());
    expect(within(panel).getByLabelText("Instance")).toHaveValue("task_new");
  });
});
