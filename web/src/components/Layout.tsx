import { NavLink, Outlet } from "react-router";
import { useSession } from "../auth/session";
import { usePendingApprovals } from "../pages/AI/AIPage";
import type { StreamStatus } from "../sse/stream";
import { useEventStream } from "../sse/useEventStream";
import { Toasts } from "./Toasts";

/** NAV is the main navigation. Every page is readable by every human role; actions are gated. */
export const NAV = [
  { to: "/runs", label: "Runs" },
  { to: "/definitions", label: "Definitions" },
  { to: "/cluster", label: "Workers & Cluster" },
  { to: "/market-data", label: "Market Data" },
  { to: "/ai", label: "AI" },
  { to: "/settings", label: "Settings" },
] as const;

const STATUS_TEXT: Record<StreamStatus, string> = {
  connecting: "Connecting…",
  live: "Live",
  reconnecting: "Reconnecting…",
  polling: "Live updates down: refreshing every 5 s",
  stopped: "Offline",
};

export function ConnectionIndicator({ status }: { status: StreamStatus }) {
  return (
    <span className={`conn conn-${status}`} role="status" aria-live="polite" title="Live updates">
      <span className="conn-dot" aria-hidden="true" />
      {STATUS_TEXT[status]}
    </span>
  );
}

/** Layout is the signed-in shell: header, navigation, the live-update connection and the page. */
export function Layout() {
  const { me, logout } = useSession();
  const status = useEventStream();
  return (
    <div className="shell">
      <a className="skip" href="#main">
        Skip to content
      </a>
      <header className="topbar">
        <span className="brand">FlowForge</span>
        <ConnectionIndicator status={status} />
        <span className="who">
          {me?.name} <span className="role">{me?.role}</span>
        </span>
        <button type="button" className="link" onClick={logout}>
          Sign out
        </button>
      </header>
      <nav aria-label="Main" className="sidenav">
        <ul>
          {NAV.map((n) => (
            <li key={n.to}>
              <NavLink to={n.to}>
                {n.label}
                {n.to === "/ai" && <PendingBadge />}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>
      <main id="main" className="content" tabIndex={-1}>
        <Outlet />
      </main>
      <Toasts />
    </div>
  );
}

/** PendingBadge counts the approvals that wait for a decision (07.03); approval events refresh it. */
function PendingBadge() {
  const q = usePendingApprovals();
  const n = q.data?.items.length ?? 0;
  if (n === 0) return null;
  const more = q.data?.next_cursor ? "+" : "";
  return (
    <span className="badge badge-warn nav-count">
      {n}
      {more}
      <span className="sr-only"> pending approvals</span>
    </span>
  );
}
