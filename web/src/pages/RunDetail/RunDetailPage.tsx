import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";
import { Link, useParams, useSearchParams } from "react-router";
import { api } from "../../api/client";
import { Dag, DAG_NODE_LIMIT, ICON } from "../../components/Dag/Dag";
import { buildDag, type DagModel } from "../../components/Dag/graph";
import { Empty, ErrorState, Loading, StatusBadge, Time } from "../../components/ui";
import { AIBanner } from "./AIBanner";
import { RunActions } from "./RunActions";
import { TaskPanel } from "./TaskPanel";

/** useRunGraph is the run and its task graph, both straight from the API (the state-diff view uses it too). */
export function useRunGraph(runId: string) {
  const run = useQuery({ queryKey: ["run", runId], queryFn: () => api.getRun(runId) });
  const tasks = useQuery({ queryKey: ["run", runId, "tasks"], queryFn: () => api.listRunTasks(runId) });
  const model = useMemo(() => (tasks.data ? buildDag(tasks.data.items) : undefined), [tasks.data]);
  return { run, tasks, model };
}

/**
 * RunDetailPage shows a run live: its DAG (up to DAG_NODE_LIMIT tasks), the task table, the actions
 * the role and state allow, and the selected task's panel (?task=<key>).
 */
export function RunDetailPage() {
  const { runId = "" } = useParams();
  const [params, setParams] = useSearchParams();
  const selected = params.get("task") ?? undefined;
  const focus = linkFocus(params);
  const select = (key?: string) => setParams(key ? { task: key } : {}, { replace: true });
  const { run, tasks, model } = useRunGraph(runId);

  if (run.isPending) return <Loading label="Loading the run" />;
  if (run.isError) return <ErrorState error={run.error} onRetry={() => void run.refetch()} />;
  const r = run.data;
  const node = model?.nodes.find((n) => n.key === selected);
  return (
    <section>
      <p className="crumbs">
        <Link to="/runs">Runs</Link> / <code>{r.id}</code>
      </p>
      <div className="heading-row">
        <h1>
          Run <code>{r.id}</code>
        </h1>
        <StatusBadge status={r.status} />
      </div>
      <RunActions run={r} />
      <AIBanner run={r} />
      <dl className="facts">
        <dt>Definition</dt>
        <dd>
          <Link to={`/definitions/${encodeURIComponent(r.definition_id)}`}>
            <code>{r.definition_id}</code>
          </Link>
        </dd>
        <dt>Created</dt>
        <dd>
          <Time value={r.created_at} /> by <code>{r.created_by}</code>
        </dd>
        <dt>Started</dt>
        <dd>
          <Time value={r.started_at ?? undefined} />
        </dd>
        <dt>Completed</dt>
        <dd>
          <Time value={r.completed_at ?? undefined} />
        </dd>
        {r.cancel_requested && (
          <>
            <dt>Cancel</dt>
            <dd>requested</dd>
          </>
        )}
      </dl>
      <h2>Tasks</h2>
      {tasks.isPending ? (
        <Loading label="Loading tasks" />
      ) : tasks.isError ? (
        <ErrorState error={tasks.error} onRetry={() => void tasks.refetch()} />
      ) : !model || model.nodes.length === 0 ? (
        <Empty title="This run has no tasks yet." />
      ) : (
        <div className={node ? "run-body with-panel" : "run-body"}>
          <div>
            {model.nodes.length <= DAG_NODE_LIMIT ? (
              <Dag model={model} selected={selected} onSelect={select} />
            ) : (
              <p className="hint">
                This run has {model.nodes.length} tasks; the graph draws at most {DAG_NODE_LIMIT}, so only the
                table is shown.
              </p>
            )}
            <TaskTable model={model} selected={selected} onSelect={select} />
          </div>
          {node && <TaskPanel key={node.key} run={r} node={node} onClose={() => select()} focus={focus} />}
        </div>
      )}
      <h2>Input</h2>
      <pre className="code">{JSON.stringify(r.input, null, 2)}</pre>
    </section>
  );
}

/** TaskTable lists the current instance of each task; it is the graph's keyboard-friendly twin. */
function TaskTable({
  model,
  selected,
  onSelect,
}: {
  model: DagModel;
  selected: string | undefined;
  onSelect: (key: string) => void;
}) {
  return (
    <table>
      <thead>
        <tr>
          <th scope="col">Task</th>
          <th scope="col">Type</th>
          <th scope="col">Status</th>
          <th scope="col">Attempts</th>
          <th scope="col">Depends on</th>
          <th scope="col">Updated</th>
        </tr>
      </thead>
      <tbody>
        {model.nodes.map(({ key, head: t, instances }) => (
          <tr key={key} aria-selected={key === selected}>
            <td>
              <button type="button" className="link" onClick={() => onSelect(key)}>
                <code>{key}</code>
              </button>
              {instances.length > 1 && <span className="muted"> (run {instances.length})</span>}
            </td>
            <td>{t.task_type}</td>
            <td>
              <span aria-hidden="true">{ICON[t.status]} </span>
              <StatusBadge status={t.status} />
            </td>
            <td>{t.attempt_count}</td>
            <td>{t.depends_on.length ? t.depends_on.join(", ") : <span className="muted">—</span>}</td>
            <td>
              <Time value={t.updated_at} />
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/** linkFocus reads what an AI evidence link asks the task panel to open: ?instance=&attempt=&lines=a-b. */
function linkFocus(p: URLSearchParams) {
  const m = /^(\d+)-(\d+)$/.exec(p.get("lines") ?? "");
  return {
    instance: p.get("instance") ?? undefined,
    attempt: p.get("attempt") ?? undefined,
    lines: m ? ([Number(m[1]), Number(m[2])] as [number, number]) : undefined,
  };
}
