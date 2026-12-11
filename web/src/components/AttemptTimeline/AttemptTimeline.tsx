import { useEffect, useState } from "react";
import type { Attempt } from "../../api/client";
import { StatusBadge, Time } from "../ui";

/** seconds formats a duration in seconds for a person: 850 ms, 12.4 s, 3 min 5 s. */
export function seconds(s: number): string {
  if (s < 1) return `${Math.round(s * 1000)} ms`;
  if (s < 60) return `${s.toFixed(1)} s`;
  return `${Math.floor(s / 60)} min ${Math.round(s % 60)} s`;
}

function duration(a: Attempt, now: number): number {
  const end = a.finished_at ? Date.parse(a.finished_at) : now;
  return Math.max(0, (end - Date.parse(a.started_at)) / 1000);
}

/** useNow is the time, ticking every second while active (a running attempt's duration grows). */
function useNow(active: boolean): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) return;
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, [active]);
  return now;
}

/**
 * AttemptTimeline lists a task's attempts, oldest first, each on a bar placed by when it started
 * and ran: its status, worker, fencing token, duration and error. now fixes the clock (tests).
 */
export function AttemptTimeline({ attempts, now: fixed }: { attempts: Attempt[]; now?: number }) {
  const ticking = useNow(fixed === undefined && attempts.some((a) => !a.finished_at));
  const now = fixed ?? ticking;
  if (attempts.length === 0) return <p className="muted">No attempts yet.</p>;
  const start = Math.min(...attempts.map((a) => Date.parse(a.started_at)));
  const span = Math.max(
    1,
    ...attempts.map((a) => Date.parse(a.started_at) - start + duration(a, now) * 1000),
  );
  return (
    <ol className="timeline">
      {attempts.map((a) => {
        const d = duration(a, now);
        const left = ((Date.parse(a.started_at) - start) / span) * 100;
        return (
          <li key={a.id}>
            <div className="timeline-head">
              <b>#{a.attempt_number}</b> <StatusBadge status={a.status} />{" "}
              <span>{a.finished_at ? seconds(d) : `running ${seconds(d)}`}</span>
            </div>
            <div className="timeline-track" aria-hidden="true">
              <span
                className={`timeline-bar tone-${a.status === "RUNNING" ? "info" : a.status === "SUCCEEDED" ? "ok" : "bad"}`}
                style={{ left: `${left}%`, width: `${Math.max(1, ((d * 1000) / span) * 100)}%` }}
              />
            </div>
            <dl className="facts compact">
              <dt>Worker</dt>
              <dd>{a.worker_id ? <code>{a.worker_id}</code> : <span className="muted">—</span>}</dd>
              <dt>Fencing token</dt>
              <dd>{a.fencing_token ?? <span className="muted">—</span>}</dd>
              <dt>Started</dt>
              <dd>
                <Time value={a.started_at} />
              </dd>
              {a.error_code && (
                <>
                  <dt>Error</dt>
                  <dd>
                    <code>{a.error_code}</code> {a.error_message}
                    {a.retryable === false && " (not retryable)"}
                  </dd>
                </>
              )}
            </dl>
          </li>
        );
      })}
    </ol>
  );
}
