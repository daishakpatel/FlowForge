import { isRouteErrorResponse, useNavigate, useRouteError } from "react-router";
import { ApiError } from "../api/client";

/** Loading is a skeleton block with an accessible label; screen readers hear one status message. */
export function Loading({ label = "Loading" }: { label?: string }) {
  return (
    <div role="status" aria-live="polite" className="skeleton">
      <span className="sr-only">{label}…</span>
      <div className="skeleton-line" />
      <div className="skeleton-line" />
      <div className="skeleton-line short" />
    </div>
  );
}

export function Empty({ title, children }: { title: string; children?: React.ReactNode }) {
  return (
    <div className="empty">
      <p className="empty-title">{title}</p>
      {children}
    </div>
  );
}

/** ErrorState shows an API error's message, code and request id, with a retry when one is given. */
export function ErrorState({ error, onRetry }: { error: unknown; onRetry?: () => void }) {
  const api = error instanceof ApiError ? error : null;
  return (
    <div role="alert" className="error-state">
      <p className="error-title">{api ? api.message : "Something went wrong."}</p>
      {api && (
        <p className="error-meta">
          <code>{api.code}</code>
          {api.requestId && (
            <>
              {" · request "}
              <code>{api.requestId}</code>
            </>
          )}
        </p>
      )}
      {api && api.details.length > 0 && (
        <ul className="error-details">
          {api.details.map((d, i) => (
            <li key={i}>{d.field ? `${d.field}: ${d.message}` : d.message}</li>
          ))}
        </ul>
      )}
      {!api && error instanceof Error && <p className="error-meta">{error.message}</p>}
      {onRetry && (
        <button type="button" onClick={onRetry}>
          Retry
        </button>
      )}
    </div>
  );
}

/** RouteError is every route's error boundary: a render error or a failed loader, with a retry. */
export function RouteError() {
  const error = useRouteError();
  const navigate = useNavigate();
  if (isRouteErrorResponse(error) && error.status === 404) {
    return <Empty title="Page not found." />;
  }
  return <ErrorState error={error} onRetry={() => navigate(0)} />;
}

const TONE: Record<string, string> = {
  SUCCEEDED: "ok",
  FAILED: "bad",
  TIMED_OUT: "bad",
  CANCELLED: "muted",
  SKIPPED: "muted",
  NEEDS_ATTENTION: "warn",
  PAUSED: "warn",
  RETRY_WAIT: "warn",
  RUNNING: "info",
  QUEUED: "info",
  ABANDONED: "warn",
  ACTIVE: "ok",
  LOST: "bad",
  DEREGISTERED: "muted",
};

/** statusTone is the colour family of a run, task, attempt or worker status. */
export function statusTone(status: string): string {
  return TONE[status] ?? "neutral";
}

/** StatusBadge renders a run or task status as text with a colour; the text carries the meaning. */
export function StatusBadge({ status }: { status: string }) {
  return <span className={`badge badge-${statusTone(status)}`}>{status}</span>;
}

export function Time({ value }: { value: string | undefined }) {
  if (!value) return <span className="muted">—</span>;
  return <time dateTime={value}>{new Date(value).toLocaleString()}</time>;
}
