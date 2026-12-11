import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Link, useParams } from "react-router";
import { api } from "../api/client";
import { canOperate, useSession } from "../auth/session";
import { Empty, ErrorState, Loading, Time } from "../components/ui";
import { toYAML } from "../lib/yaml";
import { StartRunDialog } from "./StartRunDialog";

/** useCursorPages keeps the cursors of the pages visited, for Next and Previous. */
export function useCursorPages() {
  const [stack, setStack] = useState<string[]>([]);
  return {
    cursor: stack.at(-1),
    page: stack.length + 1,
    next: (c: string) => setStack((s) => [...s, c]),
    prev: () => setStack((s) => s.slice(0, -1)),
  };
}

export function Pager({
  page,
  nextCursor,
  onNext,
  onPrev,
}: {
  page: number;
  nextCursor: string | null | undefined;
  onNext: (c: string) => void;
  onPrev: () => void;
}) {
  return (
    <nav aria-label="Pages" className="pager">
      <button type="button" className="secondary" disabled={page === 1} onClick={onPrev}>
        Previous
      </button>
      <span>Page {page}</span>
      <button
        type="button"
        className="secondary"
        disabled={!nextCursor}
        onClick={() => nextCursor && onNext(nextCursor)}
      >
        Next
      </button>
    </nav>
  );
}

export function DefinitionsPage() {
  const pages = useCursorPages();
  const q = useQuery({
    queryKey: ["workflows", pages.cursor],
    queryFn: () => api.listWorkflows(pages.cursor),
    placeholderData: keepPreviousData,
  });
  return (
    <section>
      <h1>Definitions</h1>
      {q.isPending ? (
        <Loading label="Loading definitions" />
      ) : q.isError ? (
        <ErrorState error={q.error} onRetry={() => void q.refetch()} />
      ) : q.data.items.length === 0 ? (
        <Empty title="No workflow definitions yet.">
          <p>
            Create one with <code>flowforgectl workflows create</code>.
          </p>
        </Empty>
      ) : (
        <>
          <table>
            <thead>
              <tr>
                <th scope="col">Name</th>
                <th scope="col">Version</th>
                <th scope="col">Tasks</th>
                <th scope="col">Created</th>
              </tr>
            </thead>
            <tbody>
              {q.data.items.map((w) => (
                <tr key={w.id}>
                  <td>
                    <Link to={`/definitions/${encodeURIComponent(w.id)}`}>{w.name}</Link>
                  </td>
                  <td>v{w.version}</td>
                  <td>{w.definition.tasks.length}</td>
                  <td>
                    <Time value={w.created_at} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <Pager page={pages.page} nextCursor={q.data.next_cursor} onNext={pages.next} onPrev={pages.prev} />
        </>
      )}
    </section>
  );
}

export function DefinitionDetailPage() {
  const { id = "" } = useParams();
  const role = useSession((s) => s.me?.role);
  const [starting, setStarting] = useState(false);
  const q = useQuery({ queryKey: ["workflow", id], queryFn: () => api.getWorkflow(id) });
  if (q.isPending) return <Loading label="Loading the definition" />;
  if (q.isError) return <ErrorState error={q.error} onRetry={() => void q.refetch()} />;
  const w = q.data;
  return (
    <section>
      <p className="crumbs">
        <Link to="/definitions">Definitions</Link> / {w.name}
      </p>
      <div className="heading-row">
        <h1>
          {w.name} <span className="muted">v{w.version}</span>
        </h1>
        {canOperate(role) && (
          <button type="button" onClick={() => setStarting(true)}>
            Start run
          </button>
        )}
      </div>
      <dl className="facts">
        <dt>ID</dt>
        <dd>
          <code>{w.id}</code>
        </dd>
        <dt>Created</dt>
        <dd>
          <Time value={w.created_at} /> by <code>{w.created_by}</code>
        </dd>
        <dt>Runs</dt>
        <dd>
          <Link to={`/runs?workflow=${encodeURIComponent(w.name)}`}>Runs of {w.name}</Link>
        </dd>
      </dl>
      <h2>Tasks</h2>
      <p className="hint">The DAG view arrives with task 07.02.</p>
      <table>
        <thead>
          <tr>
            <th scope="col">Task</th>
            <th scope="col">Type</th>
            <th scope="col">Depends on</th>
          </tr>
        </thead>
        <tbody>
          {w.definition.tasks.map((t) => (
            <tr key={t.id}>
              <td>
                <code>{t.id}</code>
              </td>
              <td>{t.type}</td>
              <td>{t.depends_on?.length ? t.depends_on.join(", ") : <span className="muted">—</span>}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <h2>Definition</h2>
      <pre className="code" aria-label="Definition as YAML">
        {toYAML(w.definition)}
      </pre>
      {starting && <StartRunDialog workflow={w} onClose={() => setStarting(false)} />}
    </section>
  );
}
