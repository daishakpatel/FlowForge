import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useId, type FormEvent } from "react";
import { Link, useLocation, useParams, useSearchParams } from "react-router";
import { RUN_STATUSES, api, type RunFilters, type RunStatus } from "../api/client";
import { Empty, ErrorState, Loading, StatusBadge, Time } from "../components/ui";
import { Pager, useCursorPages } from "./definitions";

/** localToRFC3339 turns a datetime-local value into the RFC 3339 instant the API filters take. */
function localToRFC3339(v: string | null): string | undefined {
  if (!v) return undefined;
  const d = new Date(v);
  return Number.isNaN(d.getTime()) ? undefined : d.toISOString();
}

/** The runs filters live in the URL, so a filtered view can be reloaded, bookmarked and shared. */
function useRunFilters() {
  const [params, setParams] = useSearchParams();
  const status = params.get("status") ?? "";
  const filters: RunFilters = {
    status: (RUN_STATUSES as readonly string[]).includes(status) ? (status as RunStatus) : "",
    workflow: params.get("workflow") ?? "",
    since: localToRFC3339(params.get("since")),
    until: localToRFC3339(params.get("until")),
  };
  return { params, setParams, filters };
}

/** RunsPage remounts the list whenever its query changes (the form, the nav link, back and forward), so the page cursor always starts again. */
export function RunsPage() {
  return <RunsList key={useLocation().search} />;
}

function RunsList() {
  const { params, setParams, filters } = useRunFilters();
  const pages = useCursorPages();
  const ids = { status: useId(), workflow: useId(), since: useId(), until: useId() };
  const q = useQuery({
    queryKey: ["runs", filters, pages.cursor],
    queryFn: () => api.listRuns(filters, pages.cursor),
    placeholderData: keepPreviousData,
  });

  function apply(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const next = new URLSearchParams();
    for (const [k, v] of new FormData(e.currentTarget)) if (typeof v === "string" && v !== "") next.set(k, v);
    setParams(next);
  }

  return (
    <section>
      <h1>Runs</h1>
      <form className="filters" onSubmit={apply} aria-label="Filter runs">
        <div>
          <label htmlFor={ids.status}>Status</label>
          <select id={ids.status} name="status" defaultValue={filters.status}>
            <option value="">Any</option>
            {RUN_STATUSES.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>
        </div>
        <div>
          <label htmlFor={ids.workflow}>Definition name</label>
          <input id={ids.workflow} name="workflow" defaultValue={filters.workflow} />
        </div>
        <div>
          <label htmlFor={ids.since}>Created after</label>
          <input id={ids.since} name="since" type="datetime-local" defaultValue={params.get("since") ?? ""} />
        </div>
        <div>
          <label htmlFor={ids.until}>Created before</label>
          <input id={ids.until} name="until" type="datetime-local" defaultValue={params.get("until") ?? ""} />
        </div>
        <button type="submit">Apply</button>
      </form>
      {q.isPending ? (
        <Loading label="Loading runs" />
      ) : q.isError ? (
        <ErrorState error={q.error} onRetry={() => void q.refetch()} />
      ) : q.data.items.length === 0 ? (
        <Empty title={params.size > 0 ? "No runs match these filters." : "No runs yet."}>
          <p>
            Start one from a <Link to="/definitions">definition</Link>.
          </p>
        </Empty>
      ) : (
        <>
          <table>
            <thead>
              <tr>
                <th scope="col">Run</th>
                <th scope="col">Status</th>
                <th scope="col">Definition</th>
                <th scope="col">Created</th>
                <th scope="col">Completed</th>
              </tr>
            </thead>
            <tbody>
              {q.data.items.map((r) => (
                <tr key={r.id}>
                  <td>
                    <Link to={`/runs/${encodeURIComponent(r.id)}`}>
                      <code>{r.id}</code>
                    </Link>
                  </td>
                  <td>
                    <StatusBadge status={r.status} />
                  </td>
                  <td>
                    <Link to={`/definitions/${encodeURIComponent(r.definition_id)}`}>
                      <code>{r.definition_id}</code>
                    </Link>
                  </td>
                  <td>
                    <Time value={r.created_at} />
                  </td>
                  <td>
                    <Time value={r.completed_at ?? undefined} />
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

export function RunDetailPage() {
  const { runId = "" } = useParams();
  const run = useQuery({ queryKey: ["run", runId], queryFn: () => api.getRun(runId) });
  const tasks = useQuery({ queryKey: ["run", runId, "tasks"], queryFn: () => api.listRunTasks(runId) });
  if (run.isPending) return <Loading label="Loading the run" />;
  if (run.isError) return <ErrorState error={run.error} onRetry={() => void run.refetch()} />;
  const r = run.data;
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
      ) : tasks.data.items.length === 0 ? (
        <Empty title="This run has no tasks yet." />
      ) : (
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
            {tasks.data.items.map((t) => (
              <tr key={t.id}>
                <td>
                  <code>{t.task_key}</code>
                </td>
                <td>{t.task_type}</td>
                <td>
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
      )}
      <h2>Input</h2>
      <pre className="code">{JSON.stringify(r.input, null, 2)}</pre>
    </section>
  );
}
