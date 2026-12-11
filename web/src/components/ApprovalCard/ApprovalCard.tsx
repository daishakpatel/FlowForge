import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { Link } from "react-router";
import { api, ApiError, type Approval } from "../../api/client";
import { ConfirmDialog } from "../ConfirmDialog";
import { toast } from "../Toasts";
import { StatusBadge, Time } from "../ui";

/** The action types FlowForge runs on approval (internal/approvals/executor.go); no other is decided here. */
const EXECUTABLE = new Set(["retry_task", "replay_range", "manual_check", "none"]);
const RISK_TONE: Record<string, string> = { low: "ok", medium: "warn", high: "bad" };
const MAX_REPLAY_MS = 24 * 3600_000; // executor.go MaxReplaySpan

type Obj = Record<string, unknown>;
const isObj = (v: unknown): v is Obj => typeof v === "object" && v !== null && !Array.isArray(v);

/** useNow is the time, refreshed every ms milliseconds (for countdowns). */
function useNow(ms: number): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), ms);
    return () => clearInterval(t);
  }, [ms]);
  return now;
}

function left(ms: number): string {
  const m = Math.floor(ms / 60_000);
  return `${Math.floor(m / 60)}h ${m % 60}m`;
}

/**
 * ApprovalCard is one approval request: the exact action and params, a preview of the checks
 * FlowForge makes before running it, its expiry, and, for an operator while it is PENDING, approve
 * (confirmed; a high-risk action needs its name typed) and reject (with a reason). The decision
 * shows at once and is replaced by the server's answer; a 409 means another operator decided first.
 */
export function ApprovalCard({
  approval,
  canDecide,
  showReport = false,
}: {
  approval: Approval;
  canDecide: boolean;
  showReport?: boolean;
}) {
  const qc = useQueryClient();
  const now = useNow(30_000);
  const [dialog, setDialog] = useState<"approve" | "reject">();
  const [conflict, setConflict] = useState(false);
  const decide = useMutation({
    mutationFn: (v: { kind: "approve" | "reject"; reason: string }) =>
      v.kind === "approve" ? api.approve(approval.id, v.reason) : api.reject(approval.id, v.reason),
    onSuccess: (a) => {
      setDialog(undefined);
      toast(`Approval ${a.id} is ${a.status}.`, a.status === "FAILED" ? "bad" : "ok");
    },
    onError: (e) => {
      if (e instanceof ApiError && e.status === 409) {
        setDialog(undefined);
        setConflict(true);
      }
    },
    onSettled: () => {
      void qc.invalidateQueries({ queryKey: ["approvals"] });
      void qc.invalidateQueries({ queryKey: ["run", approval.run_id] });
    },
  });

  // Optimistic: the decision shows while the request is in flight, then the server's answer.
  let shown = approval;
  if (decide.isPending)
    shown = { ...approval, status: decide.variables.kind === "approve" ? "APPROVED" : "REJECTED" };
  else if (decide.data && approval.status === "PENDING") shown = decide.data;

  const proposal = isObj(shown.proposal) ? shown.proposal : {};
  const params = isObj(proposal.params) ? proposal.params : {};
  const rationale = typeof proposal.rationale === "string" ? proposal.rationale : "";
  const msLeft = Date.parse(shown.expires_at) - now;
  const pending = shown.status === "PENDING";
  const expired = pending && msLeft <= 0;
  const executable = EXECUTABLE.has(shown.action_type);
  const canAct = canDecide && pending && !expired && executable;
  const result = shown.execution_result;

  return (
    <article className="card approval" aria-label={`Approval ${shown.id}`}>
      <div className="heading-row">
        <h3>
          <code>{shown.action_type}</code>
        </h3>
        <span className={`badge badge-${RISK_TONE[shown.risk] ?? "neutral"}`}>risk {shown.risk}</span>
        <StatusBadge status={shown.status} />
        {expired && <span className="badge badge-muted">expired</span>}
      </div>
      <p className="hint">
        Run <Link to={`/runs/${encodeURIComponent(shown.run_id)}`}>{shown.run_id}</Link>
        {showReport && (
          <>
            {" · "}
            <Link to={`/ai/reports/${encodeURIComponent(shown.investigation_id)}`}>report</Link>
          </>
        )}
        {" · "}requested <Time value={shown.requested_at} />
        {pending && !expired && <> · expires in {left(msLeft)}</>}
      </p>
      {rationale && <p>{rationale}</p>}
      <pre className="params" aria-label="Parameters">
        {JSON.stringify(params, null, 2)}
      </pre>
      {pending && !expired && (
        <StateCheck approval={shown} params={params} executable={executable} now={now} />
      )}
      {conflict && (
        <p className="banner banner-bad" role="alert">
          Another operator already decided this approval; it now shows its current state.
        </p>
      )}
      {shown.decided_at && (
        <p className="hint">
          {shown.status === "REJECTED" ? "Rejected" : "Approved"} by <code>{shown.decided_by}</code>{" "}
          <Time value={shown.decided_at} />
          {shown.decision_reason && <>: {shown.decision_reason}</>}
        </p>
      )}
      {result && (
        <>
          <p className={shown.status === "FAILED" ? "banner banner-bad" : "hint"}>
            {shown.status === "FAILED" ? "FlowForge did not run it" : "What FlowForge did"}
            {shown.executed_at && (
              <>
                {" "}
                (<Time value={shown.executed_at} />)
              </>
            )}
          </p>
          <pre className="params" aria-label="Execution result">
            {JSON.stringify(result, null, 2)}
          </pre>
        </>
      )}
      {canAct && (
        <div className="actions">
          <button type="button" onClick={() => setDialog("approve")} disabled={decide.isPending}>
            Approve
          </button>
          <button
            type="button"
            className="secondary"
            onClick={() => setDialog("reject")}
            disabled={decide.isPending}
          >
            Reject
          </button>
        </div>
      )}
      {dialog === "approve" && (
        <ConfirmDialog
          title={`Approve ${shown.action_type}?`}
          confirmLabel="Approve"
          confirmText={shown.risk === "high" ? shown.action_type : undefined}
          pending={decide.isPending}
          error={decide.error}
          onConfirm={() => decide.mutate({ kind: "approve", reason: "" })}
          onClose={() => setDialog(undefined)}
        >
          <p>FlowForge checks the current state again and then runs exactly these parameters:</p>
          <pre className="params">{JSON.stringify(params, null, 2)}</pre>
        </ConfirmDialog>
      )}
      {dialog === "reject" && (
        <ConfirmDialog
          title={`Reject ${shown.action_type}?`}
          confirmLabel="Reject"
          reason
          pending={decide.isPending}
          error={decide.error}
          onConfirm={(reason) => decide.mutate({ kind: "reject", reason })}
          onClose={() => setDialog(undefined)}
        >
          <p>Nothing runs. The reason is recorded with the decision.</p>
        </ConfirmDialog>
      )}
    </article>
  );
}

/** StateCheck previews the checks executor.go makes before it runs the action, on today's state. */
function StateCheck({
  approval,
  params,
  executable,
  now,
}: {
  approval: Approval;
  params: Obj;
  executable: boolean;
  now: number;
}) {
  const taskId =
    approval.action_type === "retry_task" && typeof params.task_id === "string" ? params.task_id : "";
  const run = useQuery({
    queryKey: ["run", approval.run_id],
    queryFn: () => api.getRun(approval.run_id),
    enabled: taskId !== "",
  });
  const task = useQuery({
    queryKey: ["run", approval.run_id, "task", taskId],
    queryFn: () => api.getTask(taskId),
    enabled: taskId !== "",
  });

  const checks: { ok: boolean; text: string }[] = [];
  if (!executable) {
    checks.push({
      ok: false,
      text: `FlowForge does not run ${approval.action_type}; it cannot be approved.`,
    });
  } else if (approval.action_type === "retry_task") {
    if (!taskId) checks.push({ ok: false, text: "params.task_id is missing; approving will fail." });
    if (run.data) {
      const r = run.data;
      const ok = (r.status === "FAILED" || r.status === "NEEDS_ATTENTION") && !r.cancel_requested;
      checks.push({
        ok,
        text: `run ${r.id} is ${r.status}${r.cancel_requested ? " (cancel requested)" : ""}`,
      });
    }
    if (task.data) {
      const t = task.data;
      checks.push({
        ok: t.status === "FAILED" || t.status === "TIMED_OUT",
        text: `task ${t.task_key} is ${t.status}`,
      });
      if (t.run_id !== approval.run_id) {
        checks.push({ ok: false, text: `${t.id} belongs to run ${t.run_id}; approving will fail` });
      }
    }
  } else if (approval.action_type === "replay_range") {
    const from = typeof params.from === "string" ? Date.parse(params.from) : NaN;
    const to = typeof params.to === "string" ? Date.parse(params.to) : NaN;
    const span = to - from;
    checks.push({
      ok: Number.isFinite(span) && span > 0 && span <= MAX_REPLAY_MS && from <= now,
      text: Number.isFinite(span)
        ? `replays ${Math.round(span / 60_000)} minutes (at most 24 h, not in the future)`
        : "params.from and params.to are not times; approving will fail",
    });
  } else {
    checks.push({ ok: true, text: "approving records the decision; FlowForge runs nothing" });
  }
  return (
    <div className="state-check">
      <p className="hint">
        Checked again when approved
        {approval.action_type === "retry_task" && ", with whether a rerun replaced the task"}:
      </p>
      <ul>
        {checks.map((c, i) => (
          <li key={i} className={c.ok ? "tone-ok" : "tone-bad"}>
            <span aria-hidden="true">{c.ok ? "✓ " : "✗ "}</span>
            <span className="sr-only">{c.ok ? "passes: " : "fails: "}</span>
            {c.text}
          </li>
        ))}
        {(run.isPending || task.isPending) && taskId && <li className="muted">Reading the current state…</li>}
      </ul>
    </div>
  );
}
