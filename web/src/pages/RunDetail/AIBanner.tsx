import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useId, useState } from "react";
import { Link, useNavigate } from "react-router";
import { api, type Run } from "../../api/client";
import { canOperate, useSession } from "../../auth/session";
import { ConfirmDialog } from "../../components/ConfirmDialog";

const FAILED = new Set(["FAILED", "NEEDS_ATTENTION"]);

/**
 * AIBanner tells a run's reader that an AI report exists for it (the newest) and lets an operator
 * ask for a new one on a failed run (POST /api/v1/investigations, 07.03).
 */
export function AIBanner({ run }: { run: Run }) {
  const role = useSession((s) => s.me?.role);
  const reports = useQuery({
    queryKey: ["investigations", run.id, undefined],
    queryFn: () => api.listInvestigations(run.id),
  });
  const [asking, setAsking] = useState(false);
  const latest = reports.data?.items[0];
  const failed = FAILED.has(run.status);
  if (!latest && !failed) return null;
  return (
    <div className="banner ai-banner" role="status">
      {latest ? (
        <>
          AI investigation available:{" "}
          <Link to={`/ai/reports/${encodeURIComponent(latest.id)}`}>
            report <code>{latest.id}</code>
          </Link>{" "}
          ({latest.status})
        </>
      ) : (
        <>No AI investigation of this run yet.</>
      )}
      {failed && canOperate(role) && (
        <button type="button" className="secondary" onClick={() => setAsking(true)}>
          Request investigation
        </button>
      )}
      {asking && <RequestDialog runId={run.id} onClose={() => setAsking(false)} />}
    </div>
  );
}

function RequestDialog({ runId, onClose }: { runId: string; onClose: () => void }) {
  const qc = useQueryClient();
  const navigate = useNavigate();
  const [key] = useState(() => crypto.randomUUID()); // one per dialog: a retried submit gets the same report
  const [question, setQuestion] = useState("");
  const qid = useId();
  const ask = useMutation({
    mutationFn: () => api.createInvestigation(runId, question.trim(), key),
    onSuccess: (v) => {
      void qc.invalidateQueries({ queryKey: ["investigations"] });
      void navigate(`/ai/reports/${encodeURIComponent(v.id)}`);
    },
  });
  return (
    <ConfirmDialog
      title="Ask the AI to investigate this run?"
      confirmLabel="Investigate"
      pending={ask.isPending}
      error={ask.error}
      onConfirm={() => ask.mutate()}
      onClose={onClose}
    >
      <p>The AI reads this run read-only and writes a report; anything it proposes waits for an approval.</p>
      <label htmlFor={qid}>Question (optional)</label>
      <textarea
        id={qid}
        maxLength={4000}
        rows={3}
        value={question}
        onChange={(e) => setQuestion(e.target.value)}
      />
    </ConfirmDialog>
  );
}
