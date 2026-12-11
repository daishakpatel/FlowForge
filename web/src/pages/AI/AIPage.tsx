import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Link, useSearchParams } from "react-router";
import { api } from "../../api/client";
import { canOperate, useSession } from "../../auth/session";
import { ApprovalCard } from "../../components/ApprovalCard/ApprovalCard";
import { Empty, ErrorState, Loading, Time } from "../../components/ui";
import { Pager, useCursorPages } from "../definitions";

const REPORT_TONE: Record<string, string> = {
  completed: "ok",
  insufficient_evidence: "warn",
  failed: "bad",
  pending: "info",
  running: "info",
};

/** usePendingApprovals is the inbox's first page of PENDING approvals (the nav badge counts it too). */
export function usePendingApprovals() {
  return useQuery({
    queryKey: ["approvals", "PENDING"],
    queryFn: () => api.listApprovals({ status: "PENDING" }),
  });
}

/**
 * AIPage is the approval inbox (pending and decided) and the AI reports, newest first; ?run=<id>
 * narrows the reports to one run. Every human role reads it; only an operator decides.
 */
export function AIPage() {
  const [tab, setTab] = useState<"pending" | "decided">("pending");
  const [params] = useSearchParams();
  const runId = params.get("run") ?? undefined;
  return (
    <section>
      <h1>AI</h1>
      <p className="hint">
        The AI reads FlowForge and proposes; it changes nothing. An operator approves or rejects each
        proposal, and FlowForge runs only approved ones, after checking the current state again.
      </p>
      <h2>Approvals</h2>
      <div role="tablist" aria-label="Approvals" className="tabs">
        {(["pending", "decided"] as const).map((t) => (
          <button
            key={t}
            type="button"
            role="tab"
            aria-selected={tab === t}
            className={tab === t ? "" : "secondary"}
            onClick={() => setTab(t)}
          >
            {t === "pending" ? "Pending" : "Decided"}
          </button>
        ))}
      </div>
      <div role="tabpanel">{tab === "pending" ? <PendingApprovals /> : <DecidedApprovals />}</div>
      <h2>Reports{runId && <> for run {runId}</>}</h2>
      <Reports runId={runId} />
    </section>
  );
}

function PendingApprovals() {
  const role = useSession((s) => s.me?.role);
  const q = usePendingApprovals();
  if (q.isPending) return <Loading label="Loading approvals" />;
  if (q.isError) return <ErrorState error={q.error} onRetry={() => void q.refetch()} />;
  if (q.data.items.length === 0) return <Empty title="Nothing waits for a decision." />;
  return (
    <div className="approvals">
      {q.data.items.map((a) => (
        <ApprovalCard key={a.id} approval={a} canDecide={canOperate(role)} showReport />
      ))}
      {q.data.next_cursor && <p className="hint">More are pending than shown; decide these first.</p>}
    </div>
  );
}

function DecidedApprovals() {
  const pages = useCursorPages();
  const q = useQuery({
    queryKey: ["approvals", "all", pages.cursor],
    queryFn: () => api.listApprovals({}, pages.cursor),
  });
  if (q.isPending) return <Loading label="Loading approvals" />;
  if (q.isError) return <ErrorState error={q.error} onRetry={() => void q.refetch()} />;
  // shortcut: the API filters one status at a time, so a page here can show fewer than its size; add a decided filter if that bothers anyone.
  const decided = q.data.items.filter((a) => a.status !== "PENDING");
  return (
    <>
      {decided.length === 0 ? (
        <Empty title="No decided approvals on this page." />
      ) : (
        <div className="approvals">
          {decided.map((a) => (
            <ApprovalCard key={a.id} approval={a} canDecide={false} showReport />
          ))}
        </div>
      )}
      <Pager page={pages.page} nextCursor={q.data.next_cursor} onNext={pages.next} onPrev={pages.prev} />
    </>
  );
}

function Reports({ runId }: { runId?: string }) {
  const pages = useCursorPages();
  const q = useQuery({
    queryKey: ["investigations", runId, pages.cursor],
    queryFn: () => api.listInvestigations(runId, pages.cursor),
  });
  if (q.isPending) return <Loading label="Loading reports" />;
  if (q.isError) return <ErrorState error={q.error} onRetry={() => void q.refetch()} />;
  if (q.data.items.length === 0) return <Empty title="No AI reports yet." />;
  return (
    <>
      <table>
        <thead>
          <tr>
            <th scope="col">Report</th>
            <th scope="col">Run</th>
            <th scope="col">Status</th>
            <th scope="col">Requested</th>
            <th scope="col">Finished</th>
          </tr>
        </thead>
        <tbody>
          {q.data.items.map((v) => (
            <tr key={v.id}>
              <td>
                <Link to={`/ai/reports/${encodeURIComponent(v.id)}`}>
                  <code>{v.id}</code>
                </Link>
              </td>
              <td>
                {v.run_id ? (
                  <Link to={`/runs/${encodeURIComponent(v.run_id)}`}>
                    <code>{v.run_id}</code>
                  </Link>
                ) : (
                  <span className="muted">—</span>
                )}
              </td>
              <td>
                <span className={`badge badge-${REPORT_TONE[v.status] ?? "neutral"}`}>{v.status}</span>
              </td>
              <td>
                <Time value={v.created_at} />
              </td>
              <td>
                <Time value={v.completed_at ?? undefined} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      <Pager page={pages.page} nextCursor={q.data.next_cursor} onNext={pages.next} onPrev={pages.prev} />
    </>
  );
}
