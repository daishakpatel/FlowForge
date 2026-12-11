import { QueryClient } from "@tanstack/react-query";
import { invalidateFor } from "./useEventStream";

function invalidated(e: Parameters<typeof invalidateFor>[1]) {
  const qc = new QueryClient();
  const keys: unknown[] = [];
  vi.spyOn(qc, "invalidateQueries").mockImplementation(async (f) => void keys.push(f?.queryKey));
  invalidateFor(qc, e);
  return keys;
}

describe("invalidateFor", () => {
  it("refreshes approvals, investigations and the run on an approval event (07.03)", () => {
    const keys = invalidated({
      event_id: "evt_3",
      event_type: "approval.requested",
      correlation_id: "req_9",
      payload: { approval_id: "apr_1", run_id: "run_7", action_type: "retry_task", status: "PENDING" },
    });
    expect(keys).toEqual([["approvals"], ["investigations"], ["run", "run_7"]]);
  });

  it("refreshes the run of a task event recorded in a request, from the payload's run_id", () => {
    // Inside a request (a worker report, a REST call) correlation_id is the request id.
    const keys = invalidated({
      event_id: "evt_1",
      event_type: "task.succeeded",
      correlation_id: "req_42",
      payload: { run_id: "run_7", task_id: "task_1" },
    });
    expect(keys).toEqual([["runs"], ["run", "run_7"]]);
  });

  it("falls back to a run correlation id, and refreshes no run for other events", () => {
    expect(invalidated({ event_id: "e", event_type: "run.succeeded", correlation_id: "run_8" })).toEqual([
      ["runs"],
      ["run", "run_8"],
    ]);
    // 07.02: worker and scheduler events refresh the cluster page instead, never a run.
    expect(invalidated({ event_id: "e", event_type: "worker.registered", correlation_id: "req_1" })).toEqual([
      ["cluster"],
      ["workers"],
    ]);
  });

  it("refreshes the cluster view on a scheduler leader change", () => {
    expect(
      invalidated({ event_id: "e", event_type: "scheduler.leader_changed", payload: { epoch: 4 } }),
    ).toEqual([["cluster"], ["workers"]]);
  });
});
