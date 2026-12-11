import { task } from "../../test/fixtures";
import { buildDag, layoutDag } from "./graph";

describe("buildDag", () => {
  it("makes one node per task key from the head instance, with its status as the API gives it", () => {
    const m = buildDag([
      task({ task_key: "a", status: "SUCCEEDED" }),
      task({ task_key: "b", status: "RETRY_WAIT", depends_on: ["a"] }),
    ]);
    expect(m.nodes.map((n) => [n.key, n.head.status])).toEqual([
      ["a", "SUCCEEDED"],
      ["b", "RETRY_WAIT"],
    ]);
  });

  it("groups superseded instances under their task, oldest first, the newest as head", () => {
    const m = buildDag([
      task({ id: "task_b1", task_key: "b", status: "FAILED", created_at: "2026-12-01T10:00:00Z" }),
      task({ task_key: "a", status: "SUCCEEDED" }),
      task({
        id: "task_b3",
        task_key: "b",
        status: "RUNNING",
        supersedes_task_id: "task_b2",
        created_at: "2026-12-01T10:02:00Z",
      }),
      task({
        id: "task_b2",
        task_key: "b",
        status: "FAILED",
        supersedes_task_id: "task_b1",
        created_at: "2026-12-01T10:01:00Z",
      }),
    ]);
    expect(m.nodes).toHaveLength(2);
    const b = m.nodes.find((n) => n.key === "b");
    expect(b?.head.id).toBe("task_b3");
    expect(b?.instances.map((t) => t.id)).toEqual(["task_b1", "task_b2", "task_b3"]);
  });

  it("styles an edge as conditional when the dependent task does not run only on success", () => {
    const m = buildDag([
      task({ task_key: "a" }),
      task({ task_key: "ok", depends_on: ["a"] }),
      task({ task_key: "alert", depends_on: ["a"], run_if: "on_failure" }),
      task({ task_key: "check", depends_on: ["a"], run_if: "expr", run_if_expr: "a.result.n > 3" }),
    ]);
    expect(m.edges).toEqual([
      { id: "a->ok", source: "a", target: "ok", conditional: false, label: undefined },
      { id: "a->alert", source: "a", target: "alert", conditional: true, label: "on_failure" },
      { id: "a->check", source: "a", target: "check", conditional: true, label: "a.result.n > 3" },
    ]);
  });

  it("drops an edge from a task the list does not hold rather than inventing a node", () => {
    const m = buildDag([task({ task_key: "b", depends_on: ["missing"] })]);
    expect(m.nodes.map((n) => n.key)).toEqual(["b"]);
    expect(m.edges).toEqual([]);
  });
});

describe("layoutDag", () => {
  it("places each dependency before its dependents, left to right", () => {
    const m = buildDag([
      task({ task_key: "a" }),
      task({ task_key: "b", depends_on: ["a"] }),
      task({ task_key: "c", depends_on: ["b"] }),
    ]);
    const pos = layoutDag(m);
    const x = (k: string) => pos.get(k)?.x ?? Number.NaN;
    expect(x("a")).toBeLessThan(x("b"));
    expect(x("b")).toBeLessThan(x("c"));
  });
});
