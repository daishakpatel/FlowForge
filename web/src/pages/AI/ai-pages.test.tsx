import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import axe from "axe-core";
import { createMemoryRouter, RouterProvider } from "react-router";
import { configureApi, type Me } from "../../api/client";
import { routes } from "../../App";
import { sessionApi, STORAGE_KEY, useSession } from "../../auth/session";
import { fakeApi, json } from "../../test/api";
import { attempt, task } from "../../test/fixtures";

const OPERATOR: Me = { key_id: "key_1", name: "alice", role: "operator" };
const VIEWER: Me = { key_id: "key_2", name: "bob", role: "viewer" };
const HOUR = 3600_000;

const approval = (id: string, status: string) => ({
  id,
  run_id: "run_1",
  investigation_id: "inv_1",
  proposal_index: 0,
  action_type: "retry_task",
  proposal: {
    action_type: "retry_task",
    params: { task_id: "task_fetch" },
    risk: "low",
    rationale: "transient",
  },
  risk: "low",
  status,
  requested_by: "ai",
  requested_at: new Date(Date.now() - HOUR).toISOString(),
  expires_at: new Date(Date.now() + 3 * HOUR).toISOString(),
  decided_at: status === "PENDING" ? null : new Date().toISOString(),
  decided_by: status === "PENDING" ? null : "key_1",
  decision_reason: null,
  executed_at: null,
  execution_result: null,
});
const REPORT = {
  status: "completed",
  summary: "fetch failed on an upstream timeout.",
  observed_facts: [
    { id: "f1", statement: "fetch FAILED", source: "get_task_attempts", evidence_ref: "task:task_fetch" },
  ],
  hypotheses: [
    { statement: "upstream was down", confidence: 0.7, supporting_fact_ids: ["f1"], contradicting: [] },
  ],
  proposals: [
    { action_type: "retry_task", params: { task_id: "task_fetch" }, risk: "low", rationale: "transient" },
  ],
  limitations: [],
  citations: [],
  evidence: [{ ref_id: "task:task_fetch", tool: "get_task_attempts", retrieved_at: "2026-12-11T10:00:00Z" }],
  prompt_version: "v3",
  mode: "mock",
};
const INV = (id: string, status: string, result: unknown = null) => ({
  id,
  run_id: "run_1",
  task_id: null,
  question: "Why did run run_1 fail?",
  status,
  result,
  created_at: "2026-12-11T10:00:00Z",
  completed_at: result ? "2026-12-11T10:01:00Z" : null,
});
const RUN = (status: string) => ({
  id: "run_1",
  definition_id: "wf_1",
  status,
  input: {},
  cancel_requested: false,
  created_by: "key_1",
  created_at: "2026-12-11T09:00:00Z",
  version: 1,
});
const list = (items: unknown[]) => () => json(200, { items, next_cursor: null });

function renderAt(path: string, me: Me = OPERATOR) {
  sessionStorage.setItem(STORAGE_KEY, "ff_key");
  useSession.setState({ token: "ff_key", me });
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const router = createMemoryRouter(routes, { initialEntries: [path] });
  const { container } = render(
    <QueryClientProvider client={qc}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  return { router, container };
}

/** critical is what axe rates critical on the page (jsdom has no layout, so contrast is not checked). */
async function critical(container: HTMLElement) {
  const r = await axe.run(container, { rules: { "color-contrast": { enabled: false } } });
  return r.violations.filter((v) => v.impact === "critical").map((v) => `${v.id}: ${v.help}`);
}

beforeEach(() => configureApi(sessionApi));
afterEach(() => {
  vi.unstubAllGlobals();
  useSession.setState({ token: null, me: null });
});

describe("AI page", () => {
  it("shows the pending approvals, the decided ones on their tab, the reports and a nav count", async () => {
    fakeApi({
      "GET /api/v1/approvals": (url) =>
        url.searchParams.get("status") === "PENDING"
          ? list([approval("apr_1", "PENDING")])()
          : list([approval("apr_1", "PENDING"), approval("apr_2", "EXECUTED")])(),
      "GET /api/v1/investigations": list([INV("inv_1", "completed", REPORT)]),
      "GET /api/v1/runs/run_1": () => json(200, RUN("NEEDS_ATTENTION")),
      "GET /api/v1/tasks/task_fetch": () => json(200, task({ task_key: "fetch", status: "FAILED" })),
    });
    const { container } = renderAt("/ai");
    expect(await screen.findByRole("article", { name: "Approval apr_1" })).toBeInTheDocument();
    const nav = screen.getByRole("navigation", { name: "Main" });
    expect(within(nav).getByRole("link", { name: /^AI/ })).toHaveTextContent("AI1 pending approvals");
    expect(await screen.findByRole("link", { name: "inv_1" })).toHaveAttribute("href", "/ai/reports/inv_1");
    expect(await critical(container)).toEqual([]);

    await userEvent.click(screen.getByRole("tab", { name: "Decided" }));
    expect(await screen.findByRole("article", { name: "Approval apr_2" })).toBeInTheDocument();
    expect(screen.queryByRole("article", { name: "Approval apr_1" })).toBeNull();
  });
});

describe("report page", () => {
  it("shows the report and the approvals it requested", async () => {
    fakeApi({
      "GET /api/v1/investigations/inv_1": () => json(200, INV("inv_1", "completed", REPORT)),
      "GET /api/v1/approvals": (url) =>
        url.searchParams.get("investigation_id") === "inv_1"
          ? list([approval("apr_1", "PENDING")])()
          : list([])(),
      "GET /api/v1/runs/run_1": () => json(200, RUN("NEEDS_ATTENTION")),
      "GET /api/v1/tasks/task_fetch": () => json(200, task({ task_key: "fetch", status: "FAILED" })),
    });
    const { container } = renderAt("/ai/reports/inv_1");
    expect(await screen.findByRole("heading", { name: "Observed facts" })).toBeInTheDocument();
    expect(screen.getByText("upstream was down")).toBeInTheDocument();
    expect(await screen.findByRole("article", { name: "Approval apr_1" })).toBeInTheDocument();
    expect(await screen.findByText(/task fetch is FAILED/)).toBeInTheDocument();
    expect(await critical(container)).toEqual([]);
  });

  it("says the AI is still working while the report is pending", async () => {
    fakeApi({ "GET /api/v1/investigations/inv_2": () => json(200, INV("inv_2", "running")) });
    renderAt("/ai/reports/inv_2");
    expect(await screen.findByText(/The AI service is investigating \(running\)/)).toBeInTheDocument();
  });
});

describe("run page", () => {
  const runRoutes = (status: string) => ({
    "GET /api/v1/runs/run_1": () => json(200, RUN(status)),
    "GET /api/v1/runs/run_1/tasks": list([task({ task_key: "fetch", status: "FAILED" })]),
  });

  it("offers a failed run's latest AI report and, to an operator, a new investigation", async () => {
    const calls = fakeApi({
      ...runRoutes("NEEDS_ATTENTION"),
      "GET /api/v1/investigations": (url) =>
        url.searchParams.get("run_id") === "run_1" ? list([INV("inv_1", "completed", REPORT)])() : list([])(),
      "POST /api/v1/investigations": () => json(202, INV("inv_new", "pending")),
      "GET /api/v1/investigations/inv_new": () => json(200, INV("inv_new", "pending")),
    });
    const { router } = renderAt("/runs/run_1");
    expect(await screen.findByText(/AI investigation available/)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /report inv_1/ })).toHaveAttribute("href", "/ai/reports/inv_1");

    await userEvent.click(screen.getByRole("button", { name: "Request investigation" }));
    const dialog = screen.getByRole("dialog");
    await userEvent.type(within(dialog).getByLabelText("Question (optional)"), "why the stall?");
    await userEvent.click(within(dialog).getByRole("button", { name: "Investigate" }));
    expect(await screen.findByText(/The AI service is investigating/)).toBeInTheDocument();
    expect(router.state.location.pathname).toBe("/ai/reports/inv_new");
    const post = calls.find((c) => c.method === "POST");
    expect(post?.body).toEqual({ run_id: "run_1", question: "why the stall?" });
    expect(post?.headers["Idempotency-Key"]).toMatch(/^[0-9a-f-]{36}$/);
  });

  it("offers a viewer the report but no investigation", async () => {
    fakeApi({
      ...runRoutes("FAILED"),
      "GET /api/v1/investigations": list([INV("inv_1", "completed", REPORT)]),
    });
    renderAt("/runs/run_1", VIEWER);
    expect(await screen.findByText(/AI investigation available/)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Request investigation" })).toBeNull();
  });

  it("opens the attempt and log lines an evidence link cites", async () => {
    fakeApi({
      ...runRoutes("NEEDS_ATTENTION"),
      "GET /api/v1/investigations": list([]),
      "GET /api/v1/tasks/task_fetch/attempts": list([
        attempt({ attempt_number: 1, task_id: "task_fetch", status: "FAILED" }),
        attempt({ attempt_number: 2, task_id: "task_fetch", status: "FAILED" }),
      ]),
      "GET /api/v1/attempts/att_1/logs": list(
        [1, 2, 3].map((id) => ({
          id,
          attempt_id: "att_1",
          ts: "2026-12-11T10:00:00Z",
          level: "INFO",
          message: `line ${id}`,
        })),
      ),
    });
    renderAt("/runs/run_1?task=fetch&instance=task_fetch&attempt=att_1&lines=2-2");
    const panel = await screen.findByRole("complementary", { name: "Task fetch" });
    expect(await within(panel).findByText("line 2")).toBeInTheDocument();
    expect(within(panel).getByLabelText("Attempt")).toHaveValue("att_1"); // not the newest, att_2
    expect(within(panel).getByText("line 2").closest(".logline")).toHaveClass("logline-cited");
    expect(within(panel).getByText("line 1").closest(".logline")).not.toHaveClass("logline-cited");
    expect(within(panel).getByRole("checkbox", { name: "Follow" })).not.toBeChecked();
  });
});

describe("workers page", () => {
  it("marks the worker an evidence link names", async () => {
    fakeApi({
      "GET /api/v1/workers": list(
        ["w1", "w2"].map((id) => ({
          worker_id: id,
          status: "ACTIVE",
          capacity: 4,
          active_tasks: 0,
          task_types: ["NOOP"],
          queues: ["default"],
          version: "1.0.0",
          first_seen_at: "2026-12-11T09:00:00Z",
          last_seen_at: "2026-12-11T10:00:00Z",
        })),
      ),
    });
    renderAt("/cluster#worker-w2");
    const workers = await screen.findByRole("table", { name: "Workers" });
    expect(within(workers).getByText("w2").closest("tr")).toHaveAttribute("aria-current", "true");
    expect(within(workers).getByText("w1").closest("tr")).not.toHaveAttribute("aria-current");
  });

  it("shows the cluster page when the hash is not valid percent-encoding", async () => {
    fakeApi({ "GET /api/v1/workers": list([]) });
    renderAt("/cluster#worker-%E0");
    expect(await screen.findByRole("heading", { name: "Workers & Cluster" })).toBeInTheDocument();
  });
});
