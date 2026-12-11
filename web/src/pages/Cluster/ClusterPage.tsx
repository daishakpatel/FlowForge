import { useQuery } from "@tanstack/react-query";
import { useEffect } from "react";
import { useLocation } from "react-router";
import { api, type ClusterStatus } from "../../api/client";
import { Empty, ErrorState, Loading, StatusBadge, Time } from "../../components/ui";

const REFRESH_MS = 5000; // 07.02: a leader change shows within 5 s even without an event

/**
 * ClusterPage shows the scheduler leader and its fencing epoch, the Raft KV's quorum and nodes, and
 * the workers. worker.* and scheduler.* events refresh it at once; it also polls every 5 s.
 */
/** decodeHash returns a URL hash without its #, as typed when it is not valid percent-encoding. */
function decodeHash(hash: string): string {
  try {
    return decodeURIComponent(hash.slice(1));
  } catch {
    return hash.slice(1);
  }
}

export function ClusterPage() {
  const { hash } = useLocation();
  const focused = decodeHash(hash); // #worker-<id>: an AI evidence link (07.03)
  const cluster = useQuery({
    queryKey: ["cluster"],
    queryFn: api.getClusterStatus,
    refetchInterval: REFRESH_MS,
  });
  const workers = useQuery({ queryKey: ["workers"], queryFn: api.listWorkers, refetchInterval: REFRESH_MS });
  const loaded = workers.data !== undefined;
  useEffect(() => {
    if (loaded && focused) document.getElementById(focused)?.scrollIntoView?.({ block: "center" });
  }, [loaded, focused]);
  return (
    <section>
      <h1>Workers &amp; Cluster</h1>
      {cluster.isPending ? (
        <Loading label="Loading the cluster status" />
      ) : cluster.isError ? (
        <ErrorState error={cluster.error} onRetry={() => void cluster.refetch()} />
      ) : (
        <Cluster c={cluster.data} />
      )}
      <h2>Workers</h2>
      {workers.isPending ? (
        <Loading label="Loading workers" />
      ) : workers.isError ? (
        <ErrorState error={workers.error} onRetry={() => void workers.refetch()} />
      ) : workers.data.items.length === 0 ? (
        <Empty title="No workers have registered." />
      ) : (
        <table aria-label="Workers">
          <thead>
            <tr>
              <th scope="col">Worker</th>
              <th scope="col">Status</th>
              <th scope="col">Tasks</th>
              <th scope="col">Queues</th>
              <th scope="col">Task types</th>
              <th scope="col">Version</th>
              <th scope="col">Last seen</th>
            </tr>
          </thead>
          <tbody>
            {workers.data.items.map((w) => (
              <tr
                key={w.worker_id}
                id={`worker-${w.worker_id}`}
                aria-current={focused === `worker-${w.worker_id}` ? "true" : undefined}
              >
                <td>
                  <code>{w.worker_id}</code>
                </td>
                <td>
                  <StatusBadge status={w.status} />
                </td>
                <td>
                  {w.active_tasks} of {w.capacity}
                </td>
                <td>{w.queues.join(", ")}</td>
                <td>{w.task_types.join(", ")}</td>
                <td>{w.version ?? <span className="muted">—</span>}</td>
                <td>
                  <Time value={w.last_seen_at} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}

function Cluster({ c }: { c: ClusterStatus }) {
  const s = c.scheduler;
  const raft = c.raft;
  const reachable = raft?.nodes.filter((n) => n.reachable).length ?? 0;
  return (
    <>
      {raft && (
        <p
          role="status"
          aria-label="Quorum"
          className={`banner ${raft.available ? "banner-ok" : "banner-bad"}`}
        >
          <span aria-hidden="true">{raft.available ? "✓ " : "✕ "}</span>
          {raft.available
            ? "Quorum"
            : "No quorum: the Raft KV has no leader, so no scheduler can lead"} · {reachable} of{" "}
          {raft.nodes.length} Raft nodes reachable
        </p>
      )}
      <div className="cards">
        <div className="card">
          <h2>Scheduler leader</h2>
          <dl className="facts">
            <dt>Leader</dt>
            <dd>{s.leader_id ? <code>{s.leader_id}</code> : <span className="muted">none</span>}</dd>
            <dt>Epoch</dt>
            <dd>
              {s.epoch ?? "—"}
              {s.fenced_epoch != null && s.epoch != null && s.fenced_epoch !== s.epoch && (
                <span className="badge badge-warn"> Postgres fence at {s.fenced_epoch}</span>
              )}
            </dd>
            <dt>Since</dt>
            <dd>
              <Time value={s.since ?? undefined} />
            </dd>
            <dt>Workers alive</dt>
            <dd>{c.workers.alive ?? "unknown"}</dd>
            <dt>Checked</dt>
            <dd>
              <Time value={c.fetched_at} />
            </dd>
          </dl>
        </div>
      </div>
      {raft ? (
        <>
          <h2>Raft nodes</h2>
          <p className="hint">
            Term {raft.term ?? "—"}, commit index {raft.commit_index ?? "—"}. Lag is the leader&apos;s commit
            index minus the node&apos;s match index.
          </p>
          <table aria-label="Raft nodes">
            <thead>
              <tr>
                <th scope="col">Node</th>
                <th scope="col">Address</th>
                <th scope="col">Role</th>
                <th scope="col">Reachable</th>
                <th scope="col">Match index</th>
                <th scope="col">Lag</th>
              </tr>
            </thead>
            <tbody>
              {raft.nodes.map((n) => (
                <tr key={n.id}>
                  <td>{n.id}</td>
                  <td>
                    <code>{n.addr}</code>
                  </td>
                  <td>{n.id === raft.leader_id ? <b>leader</b> : "follower"}</td>
                  <td>
                    {n.reachable ? (
                      <span className="badge badge-ok">✓ reachable</span>
                    ) : (
                      <span className="badge badge-bad">✕ unreachable</span>
                    )}
                  </td>
                  <td>{n.match_index}</td>
                  <td>{n.lag}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      ) : (
        <p className="hint">
          This cluster runs with local coordination (FF_COORDINATION=local): there is no Raft KV.
        </p>
      )}
    </>
  );
}
