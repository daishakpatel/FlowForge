// @vitest-environment node
import { EventStream, type Envelope, type StreamStatus } from "./stream";

/** A fake event-stream server: each fetch is one connection the test answers and feeds. */
class FakeServer {
  conns: { headers: Headers; send(text: string): void; end(): void; answer(status: number): void }[] = [];

  fetch = (_url: RequestInfo | URL, init?: RequestInit): Promise<Response> =>
    new Promise((resolve, reject) => {
      let ctl!: ReadableStreamDefaultController<Uint8Array>;
      const body = new ReadableStream<Uint8Array>({ start: (c) => void (ctl = c) });
      init?.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")));
      const enc = new TextEncoder();
      this.conns.push({
        headers: new Headers(init?.headers),
        send: (text) => ctl.enqueue(enc.encode(text)),
        end: () => ctl.close(),
        answer: (status) =>
          resolve(status === 200 ? new Response(body, { status }) : new Response(null, { status })),
      });
    });

  get last() {
    const c = this.conns.at(-1);
    if (!c) throw new Error("no connection yet");
    return c;
  }
}

function frame(id: number, eventId: string, type = "task.succeeded"): string {
  const env = { event_id: eventId, event_type: type, correlation_id: "run_1", aggregate_id: "task_1" };
  return `id: ${id}\nevent: ${type}\ndata: ${JSON.stringify(env)}\n\n`;
}

function setup() {
  const server = new FakeServer();
  const events: Envelope[] = [];
  const statuses: StreamStatus[] = [];
  const calls = { reset: 0, poll: 0, unauthorized: 0 };
  const stream = new EventStream({
    url: "/api/v1/events/stream",
    token: () => "ff_key",
    fetch: server.fetch,
    random: () => 0, // the shortest jittered delay: half the backoff
    onEvent: (e) => events.push(e),
    onStatus: (s) => statuses.push(s),
    onReset: () => calls.reset++,
    onPoll: () => calls.poll++,
    onUnauthorized: () => calls.unauthorized++,
  });
  return { server, events, statuses, calls, stream };
}

const tick = () => vi.advanceTimersByTimeAsync(0);

beforeEach(() => vi.useFakeTimers());
afterEach(() => vi.useRealTimers());

describe("EventStream", () => {
  it("connects with the API key in a header, not the URL, and delivers events", async () => {
    const { server, events, statuses, stream } = setup();
    stream.start();
    await tick();
    expect(server.last.headers.get("Authorization")).toBe("Bearer ff_key");
    expect(server.last.headers.get("Last-Event-ID")).toBeNull();
    server.last.answer(200);
    server.last.send(frame(1, "evt_a"));
    await tick();
    expect(events.map((e) => e.event_id)).toEqual(["evt_a"]);
    expect(statuses).toContain("live");
    stream.stop();
  });

  it("reconnects after a drop with backoff and resumes with Last-Event-ID", async () => {
    const { server, stream } = setup();
    stream.start();
    await tick();
    server.last.answer(200);
    server.last.send(frame(41, "evt_a") + frame(42, "evt_b"));
    await tick();
    server.last.end();
    await tick();
    expect(server.conns).toHaveLength(1); // waits before reconnecting
    await vi.advanceTimersByTimeAsync(500); // base 1 s, jittered down to half
    expect(server.conns).toHaveLength(2);
    expect(server.last.headers.get("Last-Event-ID")).toBe("42");
    stream.stop();
  });

  it("delivers an event once when the server repeats it", async () => {
    const { server, events, stream } = setup();
    stream.start();
    await tick();
    server.last.answer(200);
    server.last.send(frame(1, "evt_a") + frame(2, "evt_a") + frame(3, "evt_b"));
    await tick();
    expect(events.map((e) => e.event_id)).toEqual(["evt_a", "evt_b"]);
    stream.stop();
  });

  it("doubles the delay after each failed reconnect, up to the cap", async () => {
    const { server, stream } = setup();
    stream.start();
    const delays: number[] = [];
    for (let i = 0; i < 7; i++) {
      await tick();
      server.last.answer(503);
      const before = server.conns.length;
      let waited = 0;
      while (server.conns.length === before) {
        await vi.advanceTimersByTimeAsync(250);
        waited += 250;
      }
      delays.push(waited);
    }
    expect(delays).toEqual([500, 1000, 2000, 4000, 8000, 15000, 15000]); // half of 1, 2, 4 … 30 s
    stream.stop();
  });

  it("falls back to polling every 5 s after 3 failed reconnects, and refetches once live again", async () => {
    const { server, statuses, calls, stream } = setup();
    stream.start();
    for (const wait of [500, 1000]) {
      await tick();
      server.last.answer(503);
      await vi.advanceTimersByTimeAsync(wait);
    }
    await tick();
    server.last.answer(503); // the third failure
    await tick();
    expect(statuses.at(-1)).toBe("polling");
    expect(calls.poll).toBe(1); // at once, then every 5 s
    await vi.advanceTimersByTimeAsync(5000);
    expect(calls.poll).toBe(2);
    await vi.advanceTimersByTimeAsync(2000); // the reconnect attempt continues in the background
    server.last.answer(200);
    await tick();
    expect(statuses.at(-1)).toBe("live");
    expect(calls.reset).toBe(1);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(calls.poll).toBe(2); // polling stopped
    stream.stop();
  });

  it("refetches everything on a reset event", async () => {
    const { server, calls, events, stream } = setup();
    stream.start();
    await tick();
    server.last.answer(200);
    await tick();
    const before = calls.reset;
    server.last.send("id: 9\nevent: reset\ndata: {}\n\n");
    await tick();
    expect(calls.reset).toBe(before + 1);
    expect(events).toEqual([]);
    stream.stop();
  });

  it("refetches everything when it goes live with no event id to resume from", async () => {
    const { server, calls, stream } = setup();
    stream.start();
    await tick();
    server.last.answer(200); // the first connect: the page's data may predate it
    await tick();
    expect(calls.reset).toBe(1);
    server.last.end(); // dropped before any event: the server cannot replay the gap
    await vi.advanceTimersByTimeAsync(500);
    expect(server.last.headers.get("Last-Event-ID")).toBeNull();
    server.last.answer(200);
    await tick();
    expect(calls.reset).toBe(2);
    server.last.send(frame(7, "evt_a"));
    await tick();
    server.last.end(); // now it can resume, so no refetch
    await vi.advanceTimersByTimeAsync(500);
    expect(server.last.headers.get("Last-Event-ID")).toBe("7");
    server.last.answer(200);
    await tick();
    expect(calls.reset).toBe(2);
    stream.stop();
  });

  it("stops and reports a rejected key on 401", async () => {
    const { server, calls, statuses, stream } = setup();
    stream.start();
    await tick();
    server.last.answer(401);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(calls.unauthorized).toBe(1);
    expect(server.conns).toHaveLength(1);
    expect(statuses.at(-1)).toBe("stopped");
  });

  it("stop ends the connection and schedules nothing more", async () => {
    const { server, stream } = setup();
    stream.start();
    await tick();
    server.last.answer(200);
    await tick();
    stream.stop();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(server.conns).toHaveLength(1);
  });
});
