import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createMemoryRouter, RouterProvider } from "react-router";
import { configureApi, type Me } from "../api/client";
import { routes } from "../App";
import { STORAGE_KEY, sessionApi, useSession } from "../auth/session";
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
