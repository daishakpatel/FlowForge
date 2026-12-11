import { useQueryClient, type QueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { toast } from "../components/Toasts";
import { useSession } from "../auth/session";
import { EventStream, type Envelope, type StreamStatus } from "./stream";

export const STREAM_URL = "/api/v1/events/stream";

/**
 * invalidateFor marks the cached queries an event can change as stale, so TanStack Query refetches
 * the ones on screen: the cache stays the only source of truth and events never patch it by hand.
 * Run, task and attempt payloads carry run_id; correlation_id is the run id only for events recorded
 * outside a request (inside one, such as a worker report, it is the request id).
 */
export function invalidateFor(qc: QueryClient, e: Envelope): void {
  if (e.event_type.startsWith("run.") || e.event_type.startsWith("task.")) {
    void qc.invalidateQueries({ queryKey: ["runs"] });
  }
  if (e.event_type.startsWith("worker.") || e.event_type.startsWith("scheduler.")) {
    void qc.invalidateQueries({ queryKey: ["cluster"] });
    void qc.invalidateQueries({ queryKey: ["workers"] });
    return;
  }
  if (e.event_type.startsWith("approval.")) {
    void qc.invalidateQueries({ queryKey: ["approvals"] });
    void qc.invalidateQueries({ queryKey: ["investigations"] });
  }
  const p = e.payload as { run_id?: unknown } | null | undefined;
  const runId = typeof p?.run_id === "string" ? p.run_id : e.correlation_id;
  if (runId?.startsWith("run_")) void qc.invalidateQueries({ queryKey: ["run", runId] });
}

/**
 * useEventStream keeps one event stream open while a session exists and returns its status for the
 * connection indicator. It refetches every active query on a reset and while polling.
 */
export function useEventStream(url = STREAM_URL): StreamStatus {
  const qc = useQueryClient();
  const token = useSession((s) => s.token);
  const [status, setStatus] = useState<StreamStatus>("connecting");
  useEffect(() => {
    if (!token) return;
    const refetchAll = () => void qc.invalidateQueries();
    const stream = new EventStream({
      url,
      token: () => useSession.getState().token,
      onEvent: (e) => {
        invalidateFor(qc, e);
        if (e.event_type === "approval.requested") toast("The AI proposed an action that needs approval.");
      },
      onReset: refetchAll,
      onPoll: refetchAll,
      onStatus: setStatus,
      onUnauthorized: () => useSession.getState().logout(),
    });
    stream.start();
    return () => stream.stop();
  }, [token, qc, url]);
  return status;
}
