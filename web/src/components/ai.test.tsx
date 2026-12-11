import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { createMemoryRouter, RouterProvider } from "react-router";
import { configureApi, type Approval } from "../api/client";
import { sessionApi, STORAGE_KEY, useSession } from "../auth/session";
import { readReport } from "../lib/report";
import { fakeApi, json } from "../test/api";
import { must } from "../test/must";
import { ApprovalCard } from "./ApprovalCard/ApprovalCard";
import { EvidenceChip } from "./EvidenceChip/EvidenceChip";
import { ReportSections } from "./ReportSections/ReportSections";

function renderUI(ui: ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  const router = createMemoryRouter(
    [
      { path: "/", element: ui },
      { path: "*", element: <p>elsewhere</p> },
    ],
    { initialEntries: ["/"] },
  );
  render(
    <QueryClientProvider client={qc}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  const where = () => {
    const l = router.state.location;
    return l.pathname + l.search + l.hash;
  };
  return { where };
}

beforeEach(() => {
  configureApi(sessionApi);
  sessionStorage.setItem(STORAGE_KEY, "ff_key");
  useSession.setState({ token: "ff_key", me: { key_id: "key_1", name: "alice", role: "operator" } });
});
afterEach(() => {
  vi.unstubAllGlobals();
});

describe("EvidenceChip", () => {
  it.each([
    ["run:run_1", "/runs/run_1"],
    ["event:run_1:evt_1", "/runs/run_1"],
    ["worker:w1", "/cluster#worker-w1"],
    ["definition:wf_1", "/definitions/wf_1"],
    ["ohlcv:ACME:5m:1-2", "/market-data?symbol=ACME&window=5m"],
    ["snapshot:pipeline", "/market-data"],
    ["snapshot:cluster", "/cluster"],
  ])("%s links to %s", async (ref, to) => {
    const { where } = renderUI(<EvidenceChip refId={ref} />);
    await userEvent.click(await screen.findByRole("link", { name: new RegExp(ref) }));
    expect(where()).toBe(to);
  });

  it.each([
    ["task:task_9", "/runs/run_1?task=fetch"],
    ["attempt:att_2", "/runs/run_1?task=fetch&instance=task_9&attempt=att_2"],
    ["log:att_2:40-45", "/runs/run_1?task=fetch&instance=task_9&attempt=att_2&lines=40-45"],
  ])("%s looks up its run and opens %s", async (ref, to) => {
    fakeApi({
      "GET /api/v1/tasks/task_9": () => json(200, { id: "task_9", run_id: "run_1", task_key: "fetch" }),
      "GET /api/v1/attempts/att_2": () => json(200, { id: "att_2", task_id: "task_9" }),
    });
    const { where } = renderUI(<EvidenceChip refId={ref} />);
    await userEvent.click(await screen.findByRole("button", { name: new RegExp(ref) }));
    await waitFor(() => expect(where()).toBe(to));
  });

  it("shows a knowledge-base chunk, a db snapshot and an unknown ref without a link", () => {
    renderUI(
      <>
        <EvidenceChip refId="kb:runbook-retry#2" />
        <EvidenceChip refId="snapshot:db" />
        <EvidenceChip refId="javascript:alert(1)" />
      </>,
    );
    expect(screen.queryAllByRole("link")).toHaveLength(0);
    expect(screen.queryAllByRole("button")).toHaveLength(0);
    expect(screen.getByText("knowledge base")).toBeInTheDocument();
    expect(screen.getByText("unsupported reference")).toBeInTheDocument();
  });

  it("warns when the report's evidence does not contain the ref", () => {
    renderUI(<EvidenceChip refId="run:run_1" supported={false} />);
    expect(screen.getByText("not in the report's evidence")).toBeInTheDocument();
  });
});

const XSS = '<img src=x onerror="window.__xss=1"><script>window.__xss=2</script>';
const REPORT = {
  status: "completed",
  summary: "The fetch task failed twice on an upstream timeout.",
  observed_facts: [
    { id: "f1", statement: "fetch FAILED twice", source: "get_task_attempts", evidence_ref: "task:task_9" },
    { id: "f2", statement: "worker w9 was LOST", source: "get_worker", evidence_ref: "worker:w9" },
  ],
  hypotheses: [{ statement: XSS, confidence: 0.6, supporting_fact_ids: ["f1"], contradicting: [] }],
  proposals: [
    {
      action_type: "retry_task",
      params: { task_id: "task_9" },
      risk: "low",
      rationale: "transient",
      requires_approval: true,
    },
  ],
  limitations: ["Only the last 200 log lines were read."],
  citations: [{ doc_id: "runbook-retry", section: "When to retry" }],
  evidence: [
    {
      ref_id: "task:task_9",
      tool: "get_task_attempts",
      retrieved_at: "2026-12-11T10:00:00Z",
      excerpt_hash: "h",
    },
  ],
  prompt_version: "investigate-v3",
  mode: "mock",
};

describe("ReportSections", () => {
  it("renders the sections in order, facts as Observed and hypotheses as the model's", () => {
    renderUI(<ReportSections report={must(readReport(REPORT))} />);
    expect(screen.getAllByRole("heading", { level: 2 }).map((h) => h.textContent)).toEqual([
      "Summary",
      "Observed facts",
      "Hypotheses",
      "Recommendations",
      "Limitations",
      "Knowledge-base citations",
    ]);
    expect(screen.getAllByText("Observed")).toHaveLength(2);
    expect(screen.getByText("Model hypothesis")).toBeInTheDocument();
    expect(screen.getByRole("meter", { name: /confidence/i })).toHaveAttribute("value", "0.6");
    expect(screen.getByText("mock")).toBeInTheDocument();
    expect(screen.getByText("investigate-v3")).toBeInTheDocument();
    expect(screen.getByText(/runbook-retry/)).toBeInTheDocument();
  });

  it("renders a ref the model repeats without a duplicate-key warning", () => {
    const warn = vi.spyOn(console, "error").mockImplementation(() => {});
    const r = must(
      readReport({
        status: "completed",
        summary: "s",
        proposals: [
          {
            action_type: "manual_check",
            params: {},
            risk: "low",
            rationale: "look",
            evidence_refs: ["run:run_1", "run:run_1"],
          },
        ],
      }),
    );
    renderUI(<ReportSections report={r} />);
    expect(screen.getAllByText("run:run_1")).toHaveLength(2);
    expect(warn).not.toHaveBeenCalledWith(
      expect.stringContaining("same key"),
      expect.anything(),
      expect.anything(),
    );
    warn.mockRestore();
  });

  it("renders a model string as inert text", () => {
    renderUI(<ReportSections report={must(readReport(REPORT))} />);
    expect(screen.getByText(XSS)).toBeInTheDocument();
    expect(document.querySelector("img, script")).toBeNull();
    expect((window as { __xss?: number }).__xss).toBeUndefined();
  });

  it("warns on a fact whose evidence the report lacks", () => {
    renderUI(<ReportSections report={must(readReport(REPORT))} />);
    expect(screen.getAllByText("not in the report's evidence")).toHaveLength(1);
  });

  it("names what an insufficient-evidence report is missing", () => {
    const r = must(
      readReport({
        status: "insufficient_evidence",
        summary: "",
        insufficient_evidence: { missing: ["worker logs"] },
      }),
    );
    renderUI(<ReportSections report={r} />);
    expect(screen.getByRole("heading", { name: "Insufficient evidence" })).toBeInTheDocument();
    expect(screen.getByText("worker logs")).toBeInTheDocument();
  });
});

const HOUR = 3600_000;
function approval(p: Partial<Approval> = {}): Approval {
  return {
    id: "apr_1",
    run_id: "run_1",
    investigation_id: "inv_1",
    proposal_index: 0,
    action_type: "retry_task",
    proposal: {
      action_type: "retry_task",
      params: { task_id: "task_9" },
      risk: "low",
      rationale: "transient",
    },
    risk: "low",
    status: "PENDING",
    requested_by: "ai",
    requested_at: new Date(Date.now() - HOUR).toISOString(),
    expires_at: new Date(Date.now() + 3 * HOUR).toISOString(),
    decided_at: null,
    decided_by: null,
    decision_reason: null,
    executed_at: null,
    execution_result: null,
    ...p,
  } as Approval;
}

const STATE = {
  "GET /api/v1/runs/run_1": () =>
    json(200, { id: "run_1", status: "NEEDS_ATTENTION", cancel_requested: false }),
  "GET /api/v1/tasks/task_9": () =>
    json(200, { id: "task_9", run_id: "run_1", task_key: "fetch", status: "FAILED" }),
};

describe("ApprovalCard", () => {
  it("shows the exact params, the state check and the expiry", async () => {
    fakeApi(STATE);
    renderUI(<ApprovalCard approval={approval()} canDecide />);
    expect(screen.getByText(/"task_id": "task_9"/)).toBeInTheDocument();
    expect(await screen.findByText(/run run_1 is NEEDS_ATTENTION/)).toBeInTheDocument();
    expect(await screen.findByText(/task fetch is FAILED/)).toBeInTheDocument();
    expect(screen.getByText(/expires in (2h 59m|3h 0m)/)).toBeInTheDocument();
  });

  it("fails the preview of a task that belongs to another run", async () => {
    fakeApi({
      ...STATE,
      "GET /api/v1/tasks/task_9": () =>
        json(200, { id: "task_9", run_id: "run_2", task_key: "fetch", status: "FAILED" }),
    });
    renderUI(<ApprovalCard approval={approval()} canDecide />);
    const check = await screen.findByText(/task_9 belongs to run run_2/);
    expect(check.closest("li")).toHaveClass("tone-bad");
  });

  it("approves after a confirmation and shows what the server did", async () => {
    const calls = fakeApi({
      ...STATE,
      "POST /api/v1/approvals/apr_1/approve": () =>
        json(
          200,
          approval({
            status: "EXECUTED",
            decided_by: "key_1",
            execution_result: { rerun: ["task_10"] } as unknown as Approval["execution_result"],
          }),
        ),
    });
    renderUI(<ApprovalCard approval={approval()} canDecide />);
    await userEvent.click(screen.getByRole("button", { name: "Approve" }));
    await userEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Approve" }));
    expect(await screen.findByText("EXECUTED")).toBeInTheDocument();
    expect(screen.getByText(/"rerun"/)).toBeInTheDocument();
    expect(
      calls.filter((c) => c.method === "POST").map(({ method, path, body }) => ({ method, path, body })),
    ).toEqual([{ method: "POST", path: "/api/v1/approvals/apr_1/approve", body: {} }]);
  });

  it("asks for the action name before approving a high-risk action", async () => {
    fakeApi({
      ...STATE,
      "POST /api/v1/approvals/apr_1/approve": () => json(200, approval({ status: "EXECUTED" })),
    });
    renderUI(<ApprovalCard approval={approval({ risk: "high" })} canDecide />);
    await userEvent.click(screen.getByRole("button", { name: "Approve" }));
    const dialog = screen.getByRole("dialog");
    const confirm = within(dialog).getByRole("button", { name: "Approve" });
    expect(confirm).toBeDisabled();
    await userEvent.type(within(dialog).getByLabelText(/Type retry_task to confirm/), "retry_task");
    expect(confirm).toBeEnabled();
  });

  it("rejects only with a reason", async () => {
    const calls = fakeApi({
      ...STATE,
      "POST /api/v1/approvals/apr_1/reject": () =>
        json(200, approval({ status: "REJECTED", decision_reason: "no" })),
    });
    renderUI(<ApprovalCard approval={approval()} canDecide />);
    await userEvent.click(screen.getByRole("button", { name: "Reject" }));
    const dialog = screen.getByRole("dialog");
    const confirm = within(dialog).getByRole("button", { name: "Reject" });
    expect(confirm).toBeDisabled();
    await userEvent.type(within(dialog).getByLabelText("Reason"), "upstream is still down");
    await userEvent.click(confirm);
    expect(await screen.findByText("REJECTED")).toBeInTheDocument();
    expect(calls.find((c) => c.method === "POST")?.body).toEqual({ reason: "upstream is still down" });
  });

  it("says so when someone else decided first (409)", async () => {
    fakeApi({
      ...STATE,
      "POST /api/v1/approvals/apr_1/approve": () =>
        json(409, {
          error: { code: "INVALID_STATE", message: "approval is REJECTED", details: [], request_id: "r" },
        }),
    });
    renderUI(<ApprovalCard approval={approval()} canDecide />);
    await userEvent.click(screen.getByRole("button", { name: "Approve" }));
    await userEvent.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Approve" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(/already decided/);
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(screen.getByText("PENDING")).toBeInTheDocument(); // the optimistic status is rolled back
  });

  it("offers no decision once expired, to a viewer, or for an action FlowForge does not run", () => {
    fakeApi(STATE);
    renderUI(
      <>
        <ApprovalCard
          approval={approval({ id: "a", expires_at: new Date(Date.now() - 1000).toISOString() })}
          canDecide
        />
        <ApprovalCard approval={approval({ id: "b" })} canDecide={false} />
        <ApprovalCard approval={approval({ id: "c", action_type: "cancel_run" })} canDecide />
      </>,
    );
    expect(screen.queryByRole("button", { name: "Approve" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Reject" })).toBeNull();
    expect(screen.getByText("expired")).toBeInTheDocument();
  });
});
