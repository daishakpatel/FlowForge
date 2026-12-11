import { useQuery, useQueryClient, type QueryClient } from "@tanstack/react-query";
import { api, type LogLine } from "../../api/client";

/** MAX_LOG_LINES bounds what one attempt's viewer holds; past it the viewer says the log is cut. */
export const MAX_LOG_LINES = 100_000;

export interface Logs {
  lines: LogLine[];
  capped: boolean; // MAX_LOG_LINES reached; later lines were not loaded
}

/**
 * loadMore fetches the lines after the last one already held, following next_cursor until the
 * API has no more, and appends them. The first call loads the attempt's whole log.
 */
async function loadMore(attemptId: string, prev: Logs | undefined): Promise<Logs> {
  const have = prev?.lines ?? [];
  const added: LogLine[] = [];
  let after = have.length > 0 ? have[have.length - 1]?.id : undefined;
  for (;;) {
    if (have.length + added.length >= MAX_LOG_LINES) return { lines: have.concat(added), capped: true };
    const page = await api.listAttemptLogs(attemptId, after);
    added.push(...page.items);
    if (page.next_cursor == null || page.items.length === 0) break;
    after = Number(page.next_cursor);
  }
  return added.length === 0 && prev ? prev : { lines: have.concat(added), capped: false };
}

export const logsKey = (runId: string, attemptId: string) => ["run", runId, "logs", attemptId] as const;

function query(qc: QueryClient, runId: string, attemptId: string) {
  const key = logsKey(runId, attemptId);
  return { queryKey: key, queryFn: () => loadMore(attemptId, qc.getQueryData<Logs>(key)) };
}

/**
 * useLogs holds an attempt's log in the query cache. A refetch (every pollMs while the attempt is
 * running, or on an event for its run) asks only for lines after the last one held.
 */
export function useLogs(runId: string, attemptId: string | undefined, running: boolean, pollMs: number) {
  const qc = useQueryClient();
  return useQuery({
    ...query(qc, runId, attemptId ?? ""),
    enabled: attemptId !== undefined,
    refetchInterval: running ? pollMs : false,
    structuralSharing: false, // a long log is not deep-compared on every poll
  });
}
