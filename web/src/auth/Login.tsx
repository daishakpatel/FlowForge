import { useQuery } from "@tanstack/react-query";
import { useEffect, useId, useState, type FormEvent } from "react";
import { Navigate, Outlet, useLocation, useNavigate } from "react-router";
import { ApiError, api } from "../api/client";
import { ErrorState, Loading } from "../components/ui";
import { useSession } from "./session";

function loginError(err: unknown): string {
  if (err instanceof ApiError && err.status === 401) return "That key was not accepted.";
  if (err instanceof ApiError && err.status === 403) {
    return "This key has a service role (worker or ai-readonly); the dashboard needs a viewer, operator or admin key.";
  }
  if (err instanceof ApiError)
    return `${err.message} (${err.code}${err.requestId ? `, request ${err.requestId}` : ""})`;
  return "The key could not be checked.";
}

/** LoginPage checks a typed API key with GET /api/v1/me and starts a session with it. */
export function LoginPage() {
  const login = useSession((s) => s.login);
  const navigate = useNavigate();
  const from = (useLocation().state as { from?: string } | null)?.from ?? "/runs";
  const [key, setKey] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const inputId = useId();
  const errorId = useId();

  async function submit(e: FormEvent) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const token = key.trim();
      login(token, await api.me(token));
      navigate(from, { replace: true });
    } catch (err) {
      setError(loginError(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="login">
      <form onSubmit={submit} className="card login-card" aria-describedby={error ? errorId : undefined}>
        <h1>FlowForge</h1>
        <label htmlFor={inputId}>API key</label>
        <input
          id={inputId}
          type="password"
          autoComplete="off"
          spellCheck={false}
          required
          value={key}
          onChange={(e) => setKey(e.target.value)}
          aria-invalid={error ? true : undefined}
          autoFocus
        />
        <p className="hint">
          Kept for this browser tab only (session storage). Ask an admin for a key with{" "}
          <code>flowforgectl api-keys create</code>.
        </p>
        {error && (
          <p id={errorId} role="alert" className="form-error">
            {error}
          </p>
        )}
        <button type="submit" disabled={busy || key.trim() === ""}>
          {busy ? "Checking…" : "Sign in"}
        </button>
      </form>
    </main>
  );
}

/**
 * RequireAuth guards every page: with no key it sends the user to /login (remembering the page);
 * after a reload it loads the key's identity from /me before rendering. A 401 anywhere logs out
 * (main.tsx), which brings the user back here.
 */
export function RequireAuth() {
  const { token, me, setMe } = useSession();
  const location = useLocation();
  const meQuery = useQuery({ queryKey: ["me", token], queryFn: () => api.me(), enabled: !!token && !me });
  useEffect(() => {
    if (meQuery.data) setMe(meQuery.data);
  }, [meQuery.data, setMe]);
  if (!token) return <Navigate to="/login" replace state={{ from: location.pathname + location.search }} />;
  if (!me) {
    if (meQuery.isError) return <ErrorState error={meQuery.error} onRetry={() => void meQuery.refetch()} />;
    return <Loading label="Checking your key" />;
  }
  return <Outlet />;
}
