import { useQuery } from "@tanstack/react-query";
import { Link, useParams } from "react-router";
import { api } from "../../api/client";
import { canOperate, useSession } from "../../auth/session";
import { ApprovalCard } from "../../components/ApprovalCard/ApprovalCard";
import { ReportSections } from "../../components/ReportSections/ReportSections";
import { Empty, ErrorState, Loading, Time } from "../../components/ui";
import { readReport } from "../../lib/report";

const UNFINISHED = new Set(["pending", "running"]);

/**
 * ReportPage is one AI report and the approval requests its proposals made. It polls while the
 * AI service works (pending, running); a finished report never changes.
 */
export function ReportPage() {
  const { id = "" } = useParams();
  const role = useSession((s) => s.me?.role);
  const inv = useQuery({
    queryKey: ["investigations", "one", id],
    queryFn: () => api.getInvestigation(id),
    refetchInterval: (q) => (q.state.data && UNFINISHED.has(q.state.data.status) ? 3000 : false),
  });
  const finished = inv.data !== undefined && !UNFINISHED.has(inv.data.status);
  const approvals = useQuery({
    queryKey: ["approvals", "investigation", id],
    queryFn: () => api.listApprovals({ investigationId: id }),
    enabled: finished,
  });

  if (inv.isPending) return <Loading label="Loading the report" />;
  if (inv.isError) return <ErrorState error={inv.error} onRetry={() => void inv.refetch()} />;
  const v = inv.data;
  const report = readReport(v.result);
  return (
    <section>
      <p className="crumbs">
        <Link to="/ai">AI</Link> / <code>{v.id}</code>
      </p>
      <div className="heading-row">
        <h1>AI report</h1>
        <span className="badge badge-neutral">{v.status}</span>
      </div>
      <dl className="facts">
        <dt>Run</dt>
        <dd>
          {v.run_id ? (
            <Link to={`/runs/${encodeURIComponent(v.run_id)}`}>
              <code>{v.run_id}</code>
            </Link>
          ) : (
            "—"
          )}
        </dd>
        <dt>Question</dt>
        <dd>{v.question}</dd>
        <dt>Requested</dt>
        <dd>
          <Time value={v.created_at} />
        </dd>
        <dt>Finished</dt>
        <dd>
          <Time value={v.completed_at ?? undefined} />
        </dd>
      </dl>
      {!finished ? (
        <p className="banner" role="status">
          The AI service is investigating ({v.status}). This page updates when it finishes.
        </p>
      ) : report ? (
        <>
          <p className="hint">
            A finished report is never changed. The AI proposes; only an operator's approval runs anything.
          </p>
          <ReportSections report={report} />
        </>
      ) : (
        <Empty title="The report could not be read." />
      )}
      {finished && (
        <>
          <h2>Approval requests</h2>
          {approvals.isPending ? (
            <Loading label="Loading approvals" />
          ) : approvals.isError ? (
            <ErrorState error={approvals.error} onRetry={() => void approvals.refetch()} />
          ) : approvals.data.items.length === 0 ? (
            <p className="muted">This report made no approval requests.</p>
          ) : (
            <div className="approvals">
              {approvals.data.items.map((a) => (
                <ApprovalCard key={a.id} approval={a} canDecide={canOperate(role)} />
              ))}
            </div>
          )}
        </>
      )}
    </section>
  );
}
