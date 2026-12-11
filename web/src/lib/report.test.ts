import { parseRef, readReport, resolveLink, staticLink, unsupportedRefs } from "./report";

describe("readReport", () => {
  it("reads a full report and defaults what is missing", () => {
    const r = readReport({
      status: "completed",
      summary: "fetch failed",
      observed_facts: [
        { id: "f1", statement: "fetch FAILED", source: "get_task_attempts", evidence_ref: "task:t1" },
      ],
      hypotheses: [{ statement: "upstream down", confidence: 0.7, supporting_fact_ids: ["f1"] }],
      proposals: [
        { action_type: "retry_task", params: { task_id: "t1" }, risk: "low", rationale: "transient" },
      ],
      evidence: [
        {
          ref_id: "task:t1",
          tool: "get_task_attempts",
          retrieved_at: "2026-12-11T10:00:00Z",
          excerpt_hash: "ab",
        },
      ],
      prompt_version: "v3",
      mode: "mock",
    });
    expect(r).not.toBeNull();
    expect(r?.observed_facts[0]?.evidence_ref).toBe("task:t1");
    expect(r?.hypotheses[0]?.contradicting).toEqual([]);
    expect(r?.proposals[0]?.requires_approval).toBe(true);
    expect(r?.limitations).toEqual([]);
    expect(r?.mode).toBe("mock");
  });

  it("returns null for a missing result and drops malformed items instead of failing", () => {
    expect(readReport(null)).toBeNull();
    expect(readReport("text")).toBeNull();
    const r = readReport({
      status: "completed",
      observed_facts: [{ statement: 3 }, "nope", { statement: "ok", source: "s", evidence_ref: "run:r" }],
      hypotheses: [{ statement: "h", confidence: 7 }],
      limitations: ["a", 4],
    });
    expect(r?.observed_facts).toHaveLength(1);
    expect(r?.hypotheses[0]?.confidence).toBe(1); // clamped to [0, 1]
    expect(r?.limitations).toEqual(["a"]);
  });
});

describe("unsupportedRefs", () => {
  it("names the facts' refs that the report's evidence does not contain", () => {
    const r = readReport({
      status: "completed",
      observed_facts: [
        { statement: "a", source: "s", evidence_ref: "task:t1" },
        { statement: "b", source: "s", evidence_ref: "worker:w9" },
      ],
      evidence: [{ ref_id: "task:t1", tool: "t", retrieved_at: "x", excerpt_hash: "h" }],
    });
    expect(r && [...unsupportedRefs(r)]).toEqual(["worker:w9"]);
  });
});

describe("parseRef and staticLink", () => {
  it.each([
    ["run:run_1", { kind: "run", runId: "run_1" }, "/runs/run_1"],
    ["event:run_1:evt_2", { kind: "event", runId: "run_1", eventId: "evt_2" }, "/runs/run_1"],
    ["task:task_1", { kind: "task", taskId: "task_1" }, null],
    ["attempt:att_1", { kind: "attempt", attemptId: "att_1" }, null],
    ["log:att_1:3-9", { kind: "log", attemptId: "att_1", first: 3, last: 9 }, null],
    ["worker:worker-1", { kind: "worker", workerId: "worker-1" }, "/cluster#worker-worker-1"],
    ["definition:wf_1", { kind: "definition", definitionId: "wf_1" }, "/definitions/wf_1"],
    [
      "ohlcv:ACME:1m:1765400000-1765403600",
      { kind: "ohlcv", symbol: "ACME", window: "1m", from: 1765400000, to: 1765403600 },
      "/market-data?symbol=ACME&window=1m",
    ],
    ["snapshot:cluster", { kind: "snapshot", what: "cluster" }, "/cluster"],
    ["snapshot:lag", { kind: "snapshot", what: "lag" }, "/market-data"],
    ["snapshot:db", { kind: "snapshot", what: "db" }, null],
    ["kb:runbook-retry#2", { kind: "kb", docId: "runbook-retry", chunk: 2 }, null],
    ["log:att_1:9-3", { kind: "unknown", raw: "log:att_1:9-3" }, null],
    ["javascript:alert(1)", { kind: "unknown", raw: "javascript:alert(1)" }, null],
  ])("%s", (ref, parsed, link) => {
    expect(parseRef(ref)).toEqual(parsed);
    expect(staticLink(parseRef(ref))).toBe(link);
  });

  it("encodes ids into the links it builds", () => {
    expect(staticLink(parseRef("run:a/b?c"))).toBe("/runs/a%2Fb%3Fc");
  });
});

describe("resolveLink", () => {
  const lookups = {
    getTask: async (id: string) => ({ run_id: "run_1", task_key: id === "task_9" ? "fetch" : "?" }),
    getAttempt: async (id: string) => ({ id, task_id: "task_9" }),
  };
  it.each([
    ["task:task_9", "/runs/run_1?task=fetch"],
    ["attempt:att_2", "/runs/run_1?task=fetch&instance=task_9&attempt=att_2"],
    ["log:att_2:40-45", "/runs/run_1?task=fetch&instance=task_9&attempt=att_2&lines=40-45"],
    ["worker:w1", "/cluster#worker-w1"],
    ["kb:doc#1", null],
  ])("%s opens %s", async (ref, link) => {
    expect(await resolveLink(parseRef(ref), lookups)).toBe(link);
  });
});
