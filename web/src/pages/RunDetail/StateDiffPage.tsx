import { useQuery } from "@tanstack/react-query";
import { useParams } from "react-router";
import { api } from "../../api/client";
import { buildDag } from "../../components/Dag/graph";
import { ErrorState, Loading } from "../../components/ui";
import { useRunGraph } from "./RunDetailPage";

/**
 * StateDiffPage (development builds only, /debug/state-diff/:runId) sets what the run page renders,
 * the live query cache that SSE events refresh, beside a fresh read of the API, task by task.
 * data-match on [data-testid=state-diff] is "true" when they agree; Playwright waits on it.
 */
export function StateDiffPage() {
  const { runId = "" } = useParams();
  const live = useRunGraph(runId);
  const fresh = useQuery({
    queryKey: ["debug", "state-diff", runId],
    queryFn: async () => ({
      run: await api.getRun(runId),
      tasks: buildDag((await api.listRunTasks(runId)).items),
    }),
    refetchInterval: 1000,
    staleTime: 0,
  });
  if (live.run.isPending || live.tasks.isPending || fresh.isPending)
    return <Loading label="Loading both sides" />;
  const err = live.run.error ?? live.tasks.error ?? fresh.error;
  if (err) return <ErrorState error={err} />;
  if (!live.run.data || !live.model || !fresh.data) return null;

  const api_ = new Map(fresh.data.tasks.nodes.map((n) => [n.key, n]));
  const rows = live.model.nodes.map((n) => {
    const a = api_.get(n.key);
    return {
      key: n.key,
      rendered: `${n.head.status} ×${n.instances.length}`,
      actual: a ? `${a.head.status} ×${a.instances.length}` : "missing",
    };
  });
  const runRow = { key: "(run)", rendered: live.run.data.status, actual: fresh.data.run.status };
  const all = [runRow, ...rows];
  const match =
    all.every((r) => r.rendered === r.actual) && live.model.nodes.length === fresh.data.tasks.nodes.length;
  return (
    <section data-testid="state-diff" data-match={String(match)} data-run-status={fresh.data.run.status}>
      <h1>State diff</h1>
      <p>{match ? "The page matches the API." : "The page differs from the API."}</p>
      <table>
        <thead>
          <tr>
            <th scope="col">Task</th>
            <th scope="col">Rendered</th>
            <th scope="col">API</th>
          </tr>
        </thead>
        <tbody>
          {all.map((r) => (
            <tr key={r.key} data-diff={r.rendered !== r.actual}>
              <td>{r.key}</td>
              <td>{r.rendered}</td>
              <td>{r.actual}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}
