import { useId, useMemo, useState } from "react";
import type { Attempt, LogLine } from "../../api/client";
import { ErrorState, Loading } from "../ui";
import { MAX_LOG_LINES, useLogs } from "./useLogs";
import { VirtualList } from "./VirtualList";

const LEVELS = ["DEBUG", "INFO", "WARN", "ERROR"] as const;
type Level = (typeof LEVELS)[number];
const TRUNCATED = "…[truncated]"; // the API's mark on a line longer than 8 KiB (LogLine.message)
const ROW = 20;

const text = (l: LogLine) => `${l.ts} ${l.level.padEnd(5)} ${l.message}`;

/**
 * LogViewer shows one attempt's log: attempt selector, minimum level, search, follow (keep the
 * newest line in view) and download. A running attempt's log is polled every pollMs; lines arrive
 * oldest first and stay in the query cache.
 */
export function LogViewer({
  runId,
  attempts,
  pollMs = 2000,
  initialAttempt,
  highlight,
}: {
  runId: string;
  attempts: Attempt[];
  pollMs?: number;
  initialAttempt?: string; // 07.03: the attempt an evidence link opens
  highlight?: [number, number]; // 07.03: the log line ids (first, last) an evidence link opens, in initialAttempt
}) {
  const [chosen, setChosen] = useState<string | undefined>(initialAttempt);
  const [level, setLevel] = useState<Level>("DEBUG");
  const [search, setSearch] = useState("");
  const [follow, setFollow] = useState(highlight === undefined);
  const ids = { attempt: useId(), level: useId(), search: useId() };
  // Until one is chosen, show the newest attempt, so a retry's log replaces the failed one.
  const att = attempts.find((a) => a.id === chosen) ?? attempts[attempts.length - 1];
  const logs = useLogs(runId, att?.id, att?.status === "RUNNING", pollMs);

  const lines = logs.data?.lines;
  const shown = useMemo(() => {
    const min = LEVELS.indexOf(level);
    const needle = search.toLowerCase();
    return (lines ?? []).filter(
      (l) => LEVELS.indexOf(l.level) >= min && (!needle || l.message.toLowerCase().includes(needle)),
    );
  }, [lines, level, search]);

  const marked = highlight && att?.id === initialAttempt ? highlight : undefined;
  const firstMarked = marked ? shown.findIndex((l) => l.id >= marked[0] && l.id <= marked[1]) : -1;

  if (!att) return <p className="muted">No attempts yet.</p>;

  function download() {
    const blob = new Blob([(lines ?? []).map(text).join("\n") + "\n"], { type: "text/plain" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `${att?.id ?? "attempt"}.log`;
    a.click();
    const href = a.href;
    setTimeout(() => URL.revokeObjectURL(href), 1000); // Firefox and Safari start the download after click() returns
  }

  const total = lines?.length ?? 0;
  return (
    <div className="logviewer">
      <div className="toolbar">
        <label htmlFor={ids.attempt}>Attempt</label>
        <select id={ids.attempt} value={att.id} onChange={(e) => setChosen(e.target.value)}>
          {attempts.map((a) => (
            <option key={a.id} value={a.id}>
              #{a.attempt_number} · {a.status}
            </option>
          ))}
        </select>
        <label htmlFor={ids.level}>Level</label>
        <select id={ids.level} value={level} onChange={(e) => setLevel(e.target.value as Level)}>
          {LEVELS.map((l) => (
            <option key={l}>{l}</option>
          ))}
        </select>
        <label htmlFor={ids.search}>Search</label>
        <input id={ids.search} type="search" value={search} onChange={(e) => setSearch(e.target.value)} />
        <label className="check">
          <input type="checkbox" checked={follow} onChange={(e) => setFollow(e.target.checked)} /> Follow
        </label>
        <button type="button" className="secondary" onClick={download} disabled={total === 0}>
          Download
        </button>
      </div>
      {logs.isPending ? (
        <Loading label="Loading the log" />
      ) : logs.isError ? (
        <ErrorState error={logs.error} onRetry={() => void logs.refetch()} />
      ) : (
        <>
          <p className="hint" aria-live="polite">
            {total === shown.length ? `${total} lines` : `${total} lines, ${shown.length} shown`}
            {att.status === "RUNNING" && " · live"}
            {logs.data.capped && ` · only the first ${MAX_LOG_LINES.toLocaleString()} lines are loaded`}
          </p>
          <VirtualList
            count={shown.length}
            rowHeight={ROW}
            height={Math.min(400, Math.max(ROW * 3, shown.length * ROW))}
            label={`Log of attempt ${att.attempt_number}`}
            follow={follow}
            scrollTo={firstMarked >= 0 ? firstMarked : undefined}
            renderRow={(i) => <Row line={shown[i]} marked={marked} />}
          />
        </>
      )}
    </div>
  );
}

function Row({ line, marked }: { line: LogLine | undefined; marked?: [number, number] }) {
  if (!line) return null;
  const cut = line.message.endsWith(TRUNCATED);
  const hit = marked !== undefined && line.id >= marked[0] && line.id <= marked[1];
  return (
    <span className={`logline level-${line.level.toLowerCase()}${hit ? " logline-cited" : ""}`}>
      {hit && <span className="sr-only">Cited: </span>}
      <time dateTime={line.ts}>{line.ts.slice(11, 23)}</time> <b>{line.level}</b>{" "}
      <span>{cut ? line.message.slice(0, -TRUNCATED.length) : line.message}</span>
      {cut && (
        <span className="badge badge-warn" title="The API keeps at most 8 KiB of a line.">
          truncated
        </span>
      )}
    </span>
  );
}
