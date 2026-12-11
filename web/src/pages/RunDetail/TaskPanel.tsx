import { useQuery } from "@tanstack/react-query";
import { useId, useState } from "react";
import { api, type Run } from "../../api/client";
import { AttemptTimeline } from "../../components/AttemptTimeline/AttemptTimeline";
import type { DagNode } from "../../components/Dag/graph";
import { LogViewer } from "../../components/LogViewer/LogViewer";
import { ErrorState, Loading, StatusBadge, Time } from "../../components/ui";
import { RerunTask } from "./RunActions";

const RERUNNABLE = new Set(["FAILED", "TIMED_OUT", "CANCELLED"]);

function Json({ value }: { value: unknown }) {
  if (value === undefined || value === null) return <p className="muted">None.</p>;
  return <pre className="code">{JSON.stringify(value, null, 2)}</pre>;
}

/**
 * TaskPanel is the side panel of a selected task: its instances (a rerun makes a new one), facts,
 * attempts with their fencing tokens, logs, input and result.
 */
export function TaskPanel({
  run,
  node,
  onClose,
  focus,
}: {
  run: Run;
  node: DagNode;
  onClose: () => void;
  focus?: { instance?: string; attempt?: string; lines?: [number, number] }; // 07.03: an evidence link
}) {
  // Unset follows the head, so a rerun's new instance replaces the old one in the panel.
  const [chosen, setChosen] = useState<string | undefined>(() =>
    focus?.instance && focus.instance !== node.head.id ? focus.instance : undefined,
  );
  const titleId = useId();
  const instId = useId();
  const t = node.instances.find((i) => i.id === chosen) ?? node.head;
  const attempts = useQuery({
    queryKey: ["run", run.id, "attempts", t.id],
    queryFn: () => api.listTaskAttempts(t.id),
  });
  return (
    <aside className="panel card" aria-labelledby={titleId}>
      <div className="heading-row">
        <h2 id={titleId}>
          Task <code>{node.key}</code>
        </h2>
        <button type="button" className="secondary" onClick={onClose}>
          Close
        </button>
      </div>
      {node.instances.length > 1 && (
        <p>
          <label htmlFor={instId}>Instance </label>
          <select
            id={instId}
            value={t.id}
            onChange={(e) => setChosen(e.target.value === node.head.id ? undefined : e.target.value)}
          >
            {node.instances.map((i, n) => (
              <option key={i.id} value={i.id}>
                #{n + 1} {i.status} {i.id === node.head.id ? "(current)" : "(superseded)"}
              </option>
            ))}
          </select>
        </p>
      )}
      <dl className="facts">
        <dt>Status</dt>
        <dd>
          <StatusBadge status={t.status} />
        </dd>
        <dt>Type</dt>
        <dd>
          <code>{t.task_type}</code> on queue <code>{t.queue}</code>
        </dd>
        <dt>Runs</dt>
        <dd>
          {t.run_if === "expr" ? (
            <>
              if <code>{t.run_if_expr}</code>
            </>
          ) : (
            t.run_if
          )}
          {t.depends_on.length > 0 && <> after {t.depends_on.join(", ")}</>}
        </dd>
        <dt>Attempts</dt>
        <dd>
          {t.attempt_count} of {t.retry_policy.max_attempts}, {t.timeout_seconds} s each
        </dd>
        <dt>Updated</dt>
        <dd>
          <Time value={t.updated_at} />
        </dd>
      </dl>
      {t.id === node.head.id && RERUNNABLE.has(t.status) && <RerunTask run={run} taskKey={node.key} />}
      <h3>Attempts</h3>
      {attempts.isPending ? (
        <Loading label="Loading attempts" />
      ) : attempts.isError ? (
        <ErrorState error={attempts.error} onRetry={() => void attempts.refetch()} />
      ) : (
        <>
          <AttemptTimeline attempts={attempts.data.items} />
          <h3>Logs</h3>
          <LogViewer
            key={t.id}
            runId={run.id}
            attempts={attempts.data.items}
            initialAttempt={focus?.attempt}
            highlight={focus?.lines}
          />
        </>
      )}
      <h3>Input</h3>
      <Json value={t.input} />
      <h3>Result</h3>
      <Json value={t.result} />
      <p className="hint">
        Inputs and results are shown as stored. Log lines and error messages are redacted before they are
        stored: secrets appear as <code>***</code>.
      </p>
    </aside>
  );
}
