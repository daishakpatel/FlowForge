import { fireEvent, render, screen } from "@testing-library/react";
import { task } from "../../test/fixtures";
import { Dag } from "./Dag";
import { buildDag } from "./graph";

const FIXTURE = buildDag([
  task({ task_key: "extract", status: "SUCCEEDED", attempt_count: 1 }),
  task({ id: "task_load1", task_key: "load", status: "FAILED", depends_on: ["extract"] }),
  task({
    id: "task_load2",
    task_key: "load",
    status: "RETRY_WAIT",
    depends_on: ["extract"],
    attempt_count: 2,
    supersedes_task_id: "task_load1",
    created_at: "2026-12-01T10:05:00Z",
  }),
  task({ task_key: "alert", status: "SKIPPED", depends_on: ["load"], run_if: "on_failure" }),
]);

describe("Dag", () => {
  it("renders each task's status as text with a symbol, and how many runs a rerun made", () => {
    render(<Dag model={FIXTURE} selected={undefined} onSelect={() => {}} />);
    const nodes = screen.getAllByTestId("dag-node");
    expect(nodes.map((n) => [n.dataset.taskKey, n.dataset.status])).toEqual([
      ["extract", "SUCCEEDED"],
      ["load", "RETRY_WAIT"],
      ["alert", "SKIPPED"],
    ]);
    expect(nodes[1]).toHaveTextContent("↻ RETRY_WAIT (retrying) · 2 att. · run 2 of 2");
    expect(nodes[0]).toHaveTextContent("✓ SUCCEEDED");
  });

  it("reports the task key of a clicked node", () => {
    const onSelect = vi.fn();
    render(<Dag model={FIXTURE} selected={undefined} onSelect={onSelect} />);
    // fireEvent, not user-event: d3-zoom's mousedown handler needs a window jsdom does not set.
    fireEvent.click(screen.getByText("alert"));
    expect(onSelect).toHaveBeenCalledWith("alert");
  });
});
