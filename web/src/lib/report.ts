/**
 * The AI report as the dashboard reads it (00E §10, services/aiops/schemas/investigation_result.schema.json).
 * The API serves it untyped (Investigation.result), and it is model-generated, so readReport keeps
 * only well-formed parts and never throws; every string is rendered as text, never as HTML.
 */
export interface Fact {
  id: string | null;
  statement: string;
  source: string;
  evidence_ref: string;
}
export interface Hypothesis {
  statement: string;
  confidence: number;
  supporting_fact_ids: string[];
  contradicting: string[];
}
export interface Proposal {
  action_type: string;
  params: Record<string, unknown>;
  risk: string;
  rationale: string;
  requires_approval: boolean;
  evidence_refs: string[];
}
export interface Evidence {
  ref_id: string;
  tool: string;
  retrieved_at: string;
}
export interface Citation {
  doc_id: string;
  section: string;
}
export interface Report {
  status: string;
  summary: string;
  observed_facts: Fact[];
  hypotheses: Hypothesis[];
  proposals: Proposal[];
  limitations: string[];
  citations: Citation[];
  evidence: Evidence[];
  missing: string[] | null; // insufficient_evidence.missing; null when the report has none
  prompt_version: string | null;
  mode: string | null;
}

type Obj = Record<string, unknown>;
const isObj = (v: unknown): v is Obj => typeof v === "object" && v !== null && !Array.isArray(v);
const str = (v: unknown): string | null => (typeof v === "string" ? v : null);
const strs = (v: unknown): string[] =>
  Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];
const objs = (v: unknown): Obj[] => (Array.isArray(v) ? v.filter(isObj) : []);

/** readReport is result as a Report, or null when it is not an object with a status. */
export function readReport(result: unknown): Report | null {
  if (!isObj(result)) return null;
  const status = str(result.status);
  if (status === null) return null;
  const facts: Fact[] = [];
  for (const f of objs(result.observed_facts)) {
    const statement = str(f.statement);
    const ref = str(f.evidence_ref);
    if (statement !== null && ref !== null) {
      facts.push({ id: str(f.id), statement, source: str(f.source) ?? "", evidence_ref: ref });
    }
  }
  const hypotheses: Hypothesis[] = [];
  for (const h of objs(result.hypotheses)) {
    const statement = str(h.statement);
    if (statement === null) continue;
    const c = typeof h.confidence === "number" && Number.isFinite(h.confidence) ? h.confidence : 0;
    hypotheses.push({
      statement,
      confidence: Math.min(1, Math.max(0, c)),
      supporting_fact_ids: strs(h.supporting_fact_ids),
      contradicting: strs(h.contradicting),
    });
  }
  const proposals: Proposal[] = [];
  for (const p of objs(result.proposals)) {
    const action = str(p.action_type);
    if (action === null) continue;
    proposals.push({
      action_type: action,
      params: isObj(p.params) ? p.params : {},
      risk: str(p.risk) ?? "unknown",
      rationale: str(p.rationale) ?? "",
      requires_approval: p.requires_approval !== false,
      evidence_refs: strs(p.evidence_refs),
    });
  }
  const evidence: Evidence[] = [];
  for (const e of objs(result.evidence)) {
    const ref = str(e.ref_id);
    if (ref !== null)
      evidence.push({ ref_id: ref, tool: str(e.tool) ?? "", retrieved_at: str(e.retrieved_at) ?? "" });
  }
  const citations: Citation[] = [];
  for (const c of objs(result.citations)) {
    const doc = str(c.doc_id);
    if (doc !== null) citations.push({ doc_id: doc, section: str(c.section) ?? "" });
  }
  return {
    status,
    summary: str(result.summary) ?? "",
    observed_facts: facts,
    hypotheses,
    proposals,
    limitations: strs(result.limitations),
    citations,
    evidence,
    missing: isObj(result.insufficient_evidence) ? strs(result.insufficient_evidence.missing) : null,
    prompt_version: str(result.prompt_version),
    mode: str(result.mode),
  };
}

/** unsupportedRefs are the facts' evidence refs that the report's own evidence list lacks. */
export function unsupportedRefs(r: Report): Set<string> {
  const known = new Set(r.evidence.map((e) => e.ref_id));
  return new Set(r.observed_facts.map((f) => f.evidence_ref).filter((ref) => !known.has(ref)));
}

/** Ref is an evidence ref (00E §9 internal read API, plus kb:<doc>#<chunk>) parsed. */
export type Ref =
  | { kind: "run"; runId: string }
  | { kind: "event"; runId: string; eventId: string }
  | { kind: "task"; taskId: string }
  | { kind: "attempt"; attemptId: string }
  | { kind: "log"; attemptId: string; first: number; last: number }
  | { kind: "worker"; workerId: string }
  | { kind: "definition"; definitionId: string }
  | { kind: "ohlcv"; symbol: string; window: string; from: number; to: number }
  | { kind: "snapshot"; what: string }
  | { kind: "kb"; docId: string; chunk: number }
  | { kind: "unknown"; raw: string };

const SNAPSHOTS = new Set(["cluster", "db", "lag", "freshness", "pipeline", "symbols"]);

/** parseRef reads a ref; anything it does not know is "unknown" and never becomes a link. */
export function parseRef(raw: string): Ref {
  const unknown: Ref = { kind: "unknown", raw };
  const i = raw.indexOf(":");
  if (i <= 0) return unknown;
  const kind = raw.slice(0, i);
  const rest = raw.slice(i + 1);
  if (!rest) return unknown;
  const range = (s: string): [number, number] | null => {
    const m = /^(\d+)-(\d+)$/.exec(s);
    if (!m) return null;
    const a = Number(m[1]);
    const b = Number(m[2]);
    return a <= b ? [a, b] : null;
  };
  switch (kind) {
    case "run":
      return { kind, runId: rest };
    case "task":
      return { kind, taskId: rest };
    case "attempt":
      return { kind, attemptId: rest };
    case "worker":
      return { kind, workerId: rest };
    case "definition":
      return { kind, definitionId: rest };
    case "event": {
      const [runId, eventId, ...more] = rest.split(":");
      return runId && eventId && more.length === 0 ? { kind, runId, eventId } : unknown;
    }
    case "log": {
      const j = rest.lastIndexOf(":");
      const r = j > 0 ? range(rest.slice(j + 1)) : null;
      return r ? { kind, attemptId: rest.slice(0, j), first: r[0], last: r[1] } : unknown;
    }
    case "ohlcv": {
      const [symbol, window, span, ...more] = rest.split(":");
      const r = span ? range(span) : null;
      return symbol && (window === "1m" || window === "5m") && r && more.length === 0
        ? { kind, symbol, window, from: r[0], to: r[1] }
        : unknown;
    }
    case "snapshot":
      return SNAPSHOTS.has(rest) ? { kind, what: rest } : unknown;
    case "kb": {
      const m = /^(.+)#(\d+)$/.exec(rest);
      return m?.[1] ? { kind, docId: m[1], chunk: Number(m[2]) } : unknown;
    }
  }
  return unknown;
}

const enc = encodeURIComponent;

/**
 * staticLink is the dashboard page a ref opens when that needs no lookup, or null: task, attempt
 * and log refs need the API (resolveLink), and db snapshots, knowledge-base chunks and unknown refs
 * have no page.
 */
export function staticLink(ref: Ref): string | null {
  switch (ref.kind) {
    case "run":
    case "event":
      return `/runs/${enc(ref.runId)}`;
    case "worker":
      return `/cluster#worker-${enc(ref.workerId)}`;
    case "definition":
      return `/definitions/${enc(ref.definitionId)}`;
    case "ohlcv":
      return `/market-data?symbol=${enc(ref.symbol)}&window=${enc(ref.window)}`;
    case "snapshot":
      if (ref.what === "cluster") return "/cluster";
      return ref.what === "db" ? null : "/market-data";
    default:
      return null;
  }
}

/** Lookups resolveLink needs: the task and attempt routes. */
export interface RefLookups {
  getTask: (id: string) => Promise<{ run_id: string; task_key: string }>;
  getAttempt: (id: string) => Promise<{ id: string; task_id: string }>;
}

/**
 * resolveLink is the page a ref opens: the run page with the task's panel for a task, that attempt
 * selected for an attempt, and that range of log line ids highlighted for a log.
 */
export async function resolveLink(ref: Ref, api: RefLookups): Promise<string | null> {
  const panel = async (taskId: string, extra: string) => {
    const t = await api.getTask(taskId);
    return `/runs/${enc(t.run_id)}?task=${enc(t.task_key)}${extra}`; // the panel shows the key's current row
  };
  switch (ref.kind) {
    case "task":
      return panel(ref.taskId, "");
    case "attempt":
    case "log": {
      const a = await api.getAttempt(ref.attemptId);
      const lines = ref.kind === "log" ? `&lines=${ref.first}-${ref.last}` : "";
      // instance: after a rerun the attempt can belong to a superseded row of the task.
      return panel(a.task_id, `&instance=${enc(a.task_id)}&attempt=${enc(a.id)}${lines}`);
    }
    default:
      return staticLink(ref);
  }
}
