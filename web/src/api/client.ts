import type { components, paths } from "./schema";

/** Types generated from api/openapi/flowforge.v1.yaml (npm run gen:api; make web-api-check). */
export type Schemas = components["schemas"];
export type Me = Schemas["Me"];
export type Role = Schemas["Role"];
export type Workflow = Schemas["Workflow"];
export type WorkflowList = Schemas["WorkflowList"];
export type Run = Schemas["Run"];
export type RunList = Schemas["RunList"];
export type RunStatus = Schemas["RunStatus"];
export type Task = Schemas["Task"];
export type TaskList = Schemas["TaskList"];
export type TaskStatus = Schemas["TaskStatus"];

export const RUN_STATUSES: readonly RunStatus[] = [
  "CREATED",
  "RUNNING",
  "PAUSED",
  "SUCCEEDED",
  "FAILED",
  "CANCELLED",
  "NEEDS_ATTENTION",
];

/** ApiError is every failed call: the 00E §4 envelope's code, message, details and request id. */
export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly requestId?: string,
    readonly details: { message: string; field?: string }[] = [],
  ) {
    super(message);
    this.name = "ApiError";
  }
}

interface Context {
  token: () => string | null;
  onUnauthorized: () => void;
  fetch: typeof fetch;
}

let ctx: Context = { token: () => null, onUnauthorized: () => {}, fetch: (...a) => globalThis.fetch(...a) };

/** configureApi wires the session in (main.tsx; tests): where the key comes from, what a 401 does. */
export function configureApi(c: Partial<Context>): void {
  ctx = { ...ctx, ...c };
}

type Query = Record<string, string | number | undefined>;

interface Options {
  query?: Query;
  body?: unknown;
  headers?: Record<string, string>;
  token?: string; // a key being tried at login, instead of the session's
}

function statusCode(status: number): string {
  if (status === 401) return "UNAUTHENTICATED";
  if (status === 403) return "PERMISSION_DENIED";
  if (status === 404) return "NOT_FOUND";
  if (status === 429) return "RATE_LIMITED";
  if (status >= 502 && status <= 504) return "UNAVAILABLE";
  return status >= 500 ? "INTERNAL" : "INVALID_ARGUMENT";
}

async function request<T>(method: string, path: string, o: Options = {}): Promise<T> {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(o.query ?? {})) if (v !== undefined && v !== "") qs.set(k, String(v));
  const url = qs.size > 0 ? `${path}?${qs}` : path;
  const headers: Record<string, string> = { Accept: "application/json", ...o.headers };
  const token = o.token ?? ctx.token();
  if (token) headers.Authorization = `Bearer ${token}`;
  if (o.body !== undefined) headers["Content-Type"] = "application/json";
  let res: Response;
  try {
    res = await ctx.fetch(url, {
      method,
      headers,
      body: o.body === undefined ? undefined : JSON.stringify(o.body),
    });
  } catch {
    throw new ApiError(0, "NETWORK", "The FlowForge API could not be reached.");
  }
  if (!res.ok) throw await toError(res, o.token === undefined);
  return (res.status === 204 ? undefined : await res.json()) as T;
}

async function toError(res: Response, sessionKey: boolean): Promise<ApiError> {
  const header = res.headers.get("X-Request-ID") ?? undefined;
  let err = new ApiError(res.status, statusCode(res.status), `The API answered ${res.status}.`, header);
  try {
    const body = (await res.json()) as { error?: Schemas["Error"]["error"] };
    if (body.error) {
      const e = body.error;
      err = new ApiError(res.status, e.code, e.message, e.request_id || header, e.details);
    }
  } catch (parseErr) {
    console.warn("api: an error response is not the JSON envelope", parseErr);
  }
  if (res.status === 401 && sessionKey) ctx.onUnauthorized();
  return err;
}

/** path fills a generated route template, so a route the spec no longer has fails to compile. */
function path<P extends keyof paths>(template: P, params: Record<string, string> = {}): string {
  return template.replace(/\{(\w+)\}/g, (_, k: string) => encodeURIComponent(params[k] ?? ""));
}

export interface RunFilters {
  status?: RunStatus | "";
  workflow?: string;
  since?: string; // RFC 3339
  until?: string;
}

export const PAGE = 50;

/** api is every call the dashboard makes; each returns the generated response type. */
export const api = {
  me: (token?: string) => request<Me>("GET", path("/api/v1/me"), { token }),
  listWorkflows: (cursor?: string) =>
    request<WorkflowList>("GET", path("/api/v1/workflows"), { query: { limit: PAGE, cursor } }),
  getWorkflow: (id: string) => request<Workflow>("GET", path("/api/v1/workflows/{id}", { id })),
  startRun: (id: string, input: Record<string, unknown>, idempotencyKey: string) =>
    request<Run>("POST", path("/api/v1/workflows/{id}/runs", { id }), {
      body: { input },
      headers: { "Idempotency-Key": idempotencyKey },
    }),
  listRuns: (f: RunFilters, cursor?: string) =>
    request<RunList>("GET", path("/api/v1/runs"), {
      query: { limit: PAGE, cursor, status: f.status, workflow: f.workflow, since: f.since, until: f.until },
    }),
  getRun: (runId: string) => request<Run>("GET", path("/api/v1/runs/{run_id}", { run_id: runId })),
  // shortcut: one page of 200 tasks; a larger run's table is cut there until 07.02 pages it.
  listRunTasks: (runId: string) =>
    request<TaskList>("GET", path("/api/v1/runs/{run_id}/tasks", { run_id: runId }), {
      query: { limit: 200 },
    }),
};
