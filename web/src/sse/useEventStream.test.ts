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
    expect(invalidated({ event_id: "e", event_type: "worker.registered", correlation_id: "req_1" })).toEqual(
      [],
    );
  });
});
