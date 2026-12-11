import {
  Background,
  Controls,
  Handle,
  MarkerType,
  Position,
  ReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { memo, useMemo, useState } from "react";
import { statusTone } from "../ui";
import { layoutDag, NODE_HEIGHT, NODE_WIDTH, type DagModel, type DagNode } from "./graph";

/** DAG_NODE_LIMIT: past this many tasks the run page shows only the task table (07.02 §4). */
export const DAG_NODE_LIMIT = 500;

/** ICON pairs each status with a symbol, so colour is never the only cue (07.02 §5). */
export const ICON: Record<string, string> = {
  PENDING: "○",
  READY: "◔",
  QUEUED: "◑",
  RUNNING: "▶",
  RETRY_WAIT: "↻",
  SUCCEEDED: "✓",
  FAILED: "✕",
  TIMED_OUT: "⏱",
  CANCELLED: "⊘",
  SKIPPED: "⤼",
};

type TaskNode = Node<{ node: DagNode }, "task">;

const TaskNodeView = memo(function TaskNodeView({ data, selected }: NodeProps<TaskNode>) {
  const { head, instances } = data.node;
  return (
    <div
      className={`dag-node tone-${statusTone(head.status)}${selected ? " selected" : ""}`}
      data-testid="dag-node"
      data-task-key={head.task_key}
      data-status={head.status}
    >
      <Handle type="target" position={Position.Left} isConnectable={false} />
      <div className="dag-node-title">
        <code>{head.task_key}</code>
      </div>
      <div className="dag-node-meta">
        <span aria-hidden="true">{ICON[head.status] ?? "•"}</span> {head.status}
        {head.status === "RETRY_WAIT" && " (retrying)"}
        {head.attempt_count > 0 && ` · ${head.attempt_count} att.`}
        {instances.length > 1 && ` · run ${instances.length} of ${instances.length}`}
      </div>
      <Handle type="source" position={Position.Right} isConnectable={false} />
    </div>
  );
});

const nodeTypes = { task: TaskNodeView };

/** useLayout lays the graph out again only when its shape changes, not on every status update. */
function useLayout(model: DagModel) {
  const shape = `${model.nodes.map((n) => n.key).join(",")}|${model.edges.map((e) => e.id).join(",")}`;
  const [cache, setCache] = useState(() => ({ shape, pos: layoutDag(model) }));
  if (cache.shape === shape) return cache.pos;
  const next = { shape, pos: layoutDag(model) };
  setCache(next); // React's "adjust state while rendering" pattern: no extra commit, no effect
  return next.pos;
}

/**
 * Dag draws a run's tasks with their live status; selecting a node calls onSelect with its task
 * key. Conditional edges (run_if other than on_success) are dashed and labelled.
 */
export function Dag({
  model,
  selected,
  onSelect,
}: {
  model: DagModel;
  selected: string | undefined;
  onSelect: (taskKey: string) => void;
}) {
  const pos = useLayout(model);
  const nodes = useMemo<TaskNode[]>(
    () =>
      model.nodes.map((n) => ({
        id: n.key,
        type: "task",
        position: pos.get(n.key) ?? { x: 0, y: 0 },
        data: { node: n },
        selected: n.key === selected,
        width: NODE_WIDTH,
        height: NODE_HEIGHT,
        ariaLabel: `Task ${n.key}, ${n.head.status}`,
      })),
    [model, pos, selected],
  );
  const edges = useMemo<Edge[]>(
    () =>
      model.edges.map((e) => ({
        id: e.id,
        source: e.source,
        target: e.target,
        label: e.label,
        className: e.conditional ? "dag-edge-conditional" : undefined,
        style: e.conditional ? { strokeDasharray: "6 4" } : undefined,
        markerEnd: { type: MarkerType.ArrowClosed },
      })),
    [model],
  );
  return (
    <div className="dag" role="group" aria-label="Task graph">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        onNodeClick={(_, n) => onSelect(n.id)}
        nodesDraggable={false}
        nodesConnectable={false}
        fitView
        minZoom={0.2}
      >
        <Background />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
