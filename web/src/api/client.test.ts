import { must } from "../test/must";
import { ApiError, api, configureApi } from "./client";

function respond(status: number, body: unknown, headers: Record<string, string> = {}) {
  return vi.fn<typeof fetch>(
    async () =>
      new Response(body === undefined ? null : JSON.stringify(body), {
        status,
        headers: { "Content-Type": "application/json", ...headers },
      }),
  );
}

describe("api client", () => {
  it("sends the key as a Bearer header and the query without empty values", async () => {
    const fetch = respond(200, { items: [], next_cursor: null });
    configureApi({ fetch, token: () => "ff_k", onUnauthorized: () => {} });
    await api.listRuns({ status: "FAILED", workflow: "" }, "c1");
    const [url, init] = must(fetch.mock.calls[0], "fetch call");
    expect(String(url)).toBe("/api/v1/runs?limit=50&cursor=c1&status=FAILED");
    expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer ff_k");
  });

  it("turns the error envelope into an ApiError with code and request id", async () => {
    const env = {
      error: {
        code: "INVALID_WORKFLOW",
        message: "cycle",
        details: [{ message: "a→b→a" }],
        request_id: "req_1",
      },
    };
    configureApi({ fetch: respond(422, env), token: () => "k", onUnauthorized: () => {} });
    const err = await api.getWorkflow("wf_1").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({
      status: 422,
      code: "INVALID_WORKFLOW",
      message: "cycle",
      requestId: "req_1",
    });
    expect((err as ApiError).details).toEqual([{ message: "a→b→a" }]);
  });

  it("reports a body that is not the envelope by status, with the X-Request-ID header", async () => {
    configureApi({
      fetch: respond(502, "bad gateway", { "X-Request-ID": "req_2" }),
      token: () => "k",
      onUnauthorized: () => {},
    });
    await expect(api.getRun("run_1")).rejects.toMatchObject({
      status: 502,
      code: "UNAVAILABLE",
      requestId: "req_2",
    });
  });

  it("reports an unreachable API as NETWORK", async () => {
    const fetch = vi.fn(async () => {
      throw new TypeError("failed to fetch");
    });
    configureApi({ fetch, token: () => "k", onUnauthorized: () => {} });
    await expect(api.getRun("run_1")).rejects.toMatchObject({ status: 0, code: "NETWORK" });
  });

  it("calls onUnauthorized on a 401, except while logging in", async () => {
    const env = { error: { code: "UNAUTHENTICATED", message: "no", details: [], request_id: "req_3" } };
    const onUnauthorized = vi.fn();
    configureApi({ fetch: respond(401, env), token: () => "k", onUnauthorized });
    await expect(api.getRun("run_1")).rejects.toMatchObject({ code: "UNAUTHENTICATED" });
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
    await expect(api.me("ff_typed")).rejects.toMatchObject({ code: "UNAUTHENTICATED" });
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
  });

  it("starts a run with the idempotency key and the input", async () => {
    const fetch = respond(201, { id: "run_9" });
    configureApi({ fetch, token: () => "k", onUnauthorized: () => {} });
    await api.startRun("wf/1", { a: 1 }, "idem-1");
    const [url, init] = must(fetch.mock.calls[0], "fetch call");
    expect(String(url)).toBe("/api/v1/workflows/wf%2F1/runs");
    expect(init?.method).toBe("POST");
    expect(new Headers(init?.headers).get("Idempotency-Key")).toBe("idem-1");
    expect(JSON.parse(String(init?.body))).toEqual({ input: { a: 1 } });
  });
});
