import { graphlib, layout } from "@dagrejs/dagre";
import type { Task } from "../../api/client";

/**
 * DagNode is one task of the definition: every generation a rerun created (oldest first) and the
 * current one, head, whose status the node shows. Nothing here infers a status: the DAG shows the
 * API's rows as they are (07.02 §5).
 */
export interface DagNode {
  key: string;
  head: Task;
  instances: Task[];
}

/** DagEdge is a dependency; conditional when the dependent task runs other than on success. */
export interface DagEdge {
  id: string;
  source: string;
  target: string;
  conditional: boolean;
  label: string | undefined;
}

export interface DagModel {
  nodes: DagNode[];
  edges: DagEdge[];
}

/** buildDag groups the run's task rows (include_superseded) by task key, in first-seen order. */
export function buildDag(tasks: Task[]): DagModel {
  const groups = new Map<string, Task[]>();
  for (const t of tasks) groups.set(t.task_key, [...(groups.get(t.task_key) ?? []), t]);
  const nodes = [...groups].flatMap(([key, rows]): DagNode[] => {
    const instances = [...rows].sort(
      (a, b) => a.created_at.localeCompare(b.created_at) || a.id.localeCompare(b.id),
    );
    const superseded = new Set(instances.map((t) => t.supersedes_task_id));
    const head = instances.filter((t) => !superseded.has(t.id)).pop() ?? instances[instances.length - 1];
    return head ? [{ key, head, instances }] : []; // a group always has a row
  });
  const edges = nodes.flatMap(({ key, head }) =>
    head.depends_on
      .filter((dep) => groups.has(dep))
      .map((dep): DagEdge => {
        const conditional = head.run_if !== "on_success";
        const label = !conditional ? undefined : head.run_if === "expr" ? head.run_if_expr : head.run_if;
        return { id: `${dep}->${key}`, source: dep, target: key, conditional, label };
      }),
  );
  return { nodes, edges };
}

export const NODE_WIDTH = 200;
export const NODE_HEIGHT = 64;

/** layoutDag places the nodes left to right by dependency (dagre); top-left corners. */
export function layoutDag(m: DagModel): Map<string, { x: number; y: number }> {
  const g = new graphlib.Graph();
  g.setGraph({ rankdir: "LR", nodesep: 24, ranksep: 64 });
  g.setDefaultEdgeLabel(() => ({}));
  for (const n of m.nodes) g.setNode(n.key, { width: NODE_WIDTH, height: NODE_HEIGHT });
  for (const e of m.edges) g.setEdge(e.source, e.target);
  layout(g);
  return new Map(
    m.nodes.map((n) => {
      const p = g.node(n.key);
      return [n.key, { x: p.x - NODE_WIDTH / 2, y: p.y - NODE_HEIGHT / 2 }];
    }),
  );
}
