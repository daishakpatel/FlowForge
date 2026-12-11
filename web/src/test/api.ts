/** Test helpers for components and pages that call the API through fetch. */

export type Handler = (url: URL, init: RequestInit) => Response;
export interface Call {
  method: string;
  path: string;
  body: unknown;
  headers: Record<string, string>;
}

export const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

export const apiError = (status: number, code: string, message = code) =>
  json(status, { error: { code, message, details: [], request_id: "req_test" } });

/**
 * fakeApi stubs fetch: it answers "METHOD /path" from routes (404 otherwise), records each call,
 * and holds the event stream open until it is aborted.
 */
export function fakeApi(routes: Record<string, Handler>): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn((input: RequestInfo | URL, init: RequestInit = {}) => {
      const url = new URL(String(input), "http://localhost");
      const method = init.method ?? "GET";
      if (url.pathname === "/api/v1/events/stream") {
        return new Promise<Response>((_, reject) =>
          init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))),
        );
      }
      calls.push({
        method,
        path: url.pathname,
        body: init.body ? JSON.parse(String(init.body)) : undefined,
        headers: (init.headers ?? {}) as Record<string, string>,
      });
      const h = routes[`${method} ${url.pathname}`];
      return Promise.resolve(h ? h(url, init) : apiError(404, "NOT_FOUND"));
    }),
  );
  return calls;
}
