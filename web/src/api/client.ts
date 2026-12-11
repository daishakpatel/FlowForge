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
export type Attempt = Schemas["Attempt"];
export type AttemptList = Schemas["AttemptList"];
export type LogLine = Schemas["LogLine"];
export type LogLineList = Schemas["LogLineList"];
export type RerunResponse = Schemas["RerunResponse"];
export type Worker = Schemas["Worker"];
export type WorkerList = Schemas["WorkerList"];
export type ClusterStatus = Schemas["ClusterStatus"];
export type MarketFreshness = Schemas["MarketFreshness"];
export type MarketPipeline = Schemas["MarketPipeline"];
export type MarketWindowList = Schemas["MarketWindowList"];
export type MarketSymbolList = Schemas["MarketSymbolList"];
export type MarketQuality = Schemas["MarketQuality"];
export type Approval = Schemas["Approval"];
export type ApprovalList = Schemas["ApprovalList"];
export type ApprovalStatus = Approval["status"];
export type Investigation = Schemas["Investigation"];
export type InvestigationList = Schemas["InvestigationList"];
export type WindowSize = "1m" | "5m";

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
  // Every generation of every task (the route is not paginated), so the DAG can group reruns.
  listRunTasks: (runId: string) =>
    request<TaskList>("GET", path("/api/v1/runs/{run_id}/tasks", { run_id: runId }), {
      query: { include_superseded: "true" },
    }),
  listTaskAttempts: (taskId: string) =>
    request<AttemptList>("GET", path("/api/v1/tasks/{task_id}/attempts", { task_id: taskId })),
  listAttemptLogs: (attemptId: string, afterId?: number) =>
    request<LogLineList>("GET", path("/api/v1/attempts/{attempt_id}/logs", { attempt_id: attemptId }), {
      query: { after_id: afterId, limit: 200 },
    }),

  // Run actions (operator). Only start-run stores Idempotency-Key, so the key only marks one
  // confirmation: a repeated pause or cancel returns the run unchanged, but a repeated resume is
  // INVALID_STATE and a repeated retry or rerun 409; the dialog shows that error, and the run's
  // refetch shows its real state.
  cancelRun: (runId: string, key: string) => action<Run>("/api/v1/runs/{run_id}/cancel", runId, key),
  pauseRun: (runId: string, key: string) => action<Run>("/api/v1/runs/{run_id}/pause", runId, key),
  resumeRun: (runId: string, key: string) => action<Run>("/api/v1/runs/{run_id}/resume", runId, key),
  retryRun: (runId: string, reason: string, key: string) =>
    action<RerunResponse>("/api/v1/runs/{run_id}/retry", runId, key, { reason }),
  rerunTasks: (runId: string, taskKeys: string[], reason: string, key: string) =>
    action<RerunResponse>("/api/v1/runs/{run_id}/rerun", runId, key, { task_ids: taskKeys, reason }),

  getTask: (taskId: string) => request<Task>("GET", path("/api/v1/tasks/{task_id}", { task_id: taskId })),
  getAttempt: (attemptId: string) =>
    request<Attempt>("GET", path("/api/v1/attempts/{attempt_id}", { attempt_id: attemptId })),

  // AI reports and approvals (07.03). Approve and reject are operator actions; the API decides.
  listInvestigations: (runId?: string, cursor?: string) =>
    request<InvestigationList>("GET", path("/api/v1/investigations"), {
      query: { limit: PAGE, cursor, run_id: runId },
    }),
  getInvestigation: (id: string) =>
    request<Investigation>(
      "GET",
      path("/api/v1/investigations/{investigation_id}", { investigation_id: id }),
    ),
  createInvestigation: (runId: string, question: string, key: string) =>
    request<Investigation>("POST", path("/api/v1/investigations"), {
      body: { run_id: runId, question },
      headers: { "Idempotency-Key": key },
    }),
  listApprovals: (
    f: { status?: ApprovalStatus; runId?: string; investigationId?: string },
    cursor?: string,
  ) =>
    request<ApprovalList>("GET", path("/api/v1/approvals"), {
      query: { limit: PAGE, cursor, status: f.status, run_id: f.runId, investigation_id: f.investigationId },
    }),
  getApproval: (id: string) =>
    request<Approval>("GET", path("/api/v1/approvals/{approval_id}", { approval_id: id })),
  approve: (id: string, reason: string) =>
    request<Approval>("POST", path("/api/v1/approvals/{approval_id}/approve", { approval_id: id }), {
      body: reason ? { reason } : {},
    }),
  reject: (id: string, reason: string) =>
    request<Approval>("POST", path("/api/v1/approvals/{approval_id}/reject", { approval_id: id }), {
      body: { reason },
    }),

  listWorkers: () => request<WorkerList>("GET", path("/api/v1/workers")),
  getClusterStatus: () => request<ClusterStatus>("GET", path("/api/v1/cluster/status")),

  listMarketSymbols: () => request<MarketSymbolList>("GET", path("/api/v1/marketdata/symbols")),
  listMarketWindows: (symbol: string, window: WindowSize, from: string, cursor?: string) =>
    request<MarketWindowList>("GET", path("/api/v1/marketdata/ohlcv"), {
      query: { symbol, window, from, cursor, limit: 1000 },
    }),
  getMarketFreshness: (top: number) =>
    request<MarketFreshness>("GET", path("/api/v1/marketdata/freshness"), { query: { top } }),
  getMarketPipeline: () => request<MarketPipeline>("GET", path("/api/v1/marketdata/pipeline")),
  getMarketQuality: (symbol: string, window: WindowSize, from: string) =>
    request<MarketQuality>("GET", path("/api/v1/marketdata/quality"), { query: { symbol, window, from } }),
};

type ActionPath =
  | "/api/v1/runs/{run_id}/cancel"
  | "/api/v1/runs/{run_id}/pause"
  | "/api/v1/runs/{run_id}/resume"
  | "/api/v1/runs/{run_id}/retry"
  | "/api/v1/runs/{run_id}/rerun";

function action<T>(template: ActionPath, runId: string, key: string, body?: unknown): Promise<T> {
  return request<T>("POST", path(template, { run_id: runId }), {
    body,
    headers: { "Idempotency-Key": key },
  });
}
