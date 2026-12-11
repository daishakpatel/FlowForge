import { SSEParser, type SSEFrame } from "./parse";

/** The event envelope (00E §7) as the stream's `data:` carries it; the UI reads only these fields. */
export interface Envelope {
  event_id: string;
  event_type: string;
  correlation_id?: string; // the run id for run, task and attempt events
  aggregate_id?: string;
  occurred_at?: string;
  payload?: unknown;
}

/** connecting: first attempt; live: stream open; reconnecting: backing off; polling: fallback. */
export type StreamStatus = "connecting" | "live" | "reconnecting" | "polling" | "stopped";

export interface EventStreamOptions {
  url: string;
  token: () => string | null;
  onEvent: (e: Envelope) => void;
  /** Refetch everything: the server sent `reset`, or the stream is back after polling. */
  onReset: () => void;
  /** Called at once and every pollIntervalMs while the stream is down past the fallback point. */
  onPoll: () => void;
  onStatus: (s: StreamStatus) => void;
  onUnauthorized: () => void;
  fetch?: typeof fetch;
  random?: () => number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  failuresBeforePolling?: number;
  pollIntervalMs?: number;
}

const SEEN_MAX = 1000; // event ids remembered for de-duplication

/**
 * EventStream keeps GET /api/v1/events/stream open (FR-UI-07). It sends the API key in the
 * Authorization header, never the URL, so it reads the stream with fetch instead of EventSource.
 *
 * - Reconnect: after a drop or a failed attempt it waits min(max, base·2^(n-1)), jittered to
 *   between half and all of it, and resumes with Last-Event-ID, so the server replays what was
 *   missed. A stream that opened and then dropped counts as the first failure again.
 * - Duplicates: the server sends events at least once; an event_id already seen is dropped.
 * - Fallback: after failuresBeforePolling consecutive failures it calls onPoll every
 *   pollIntervalMs while it keeps reconnecting; once live again it stops polling and calls onReset.
 * - A 401 stops the stream and calls onUnauthorized: retrying a rejected key cannot succeed.
 */
export class EventStream {
  lastEventId: string | undefined;
  private failures = 0;
  private stopped = true;
  private abort: AbortController | undefined;
  private sleepTimer: ReturnType<typeof setTimeout> | undefined;
  private wake: (() => void) | undefined;
  private pollTimer: ReturnType<typeof setInterval> | undefined;
  private seen = new Set<string>();
  private readonly o: Required<EventStreamOptions>;

  constructor(opts: EventStreamOptions) {
    this.o = {
      fetch: (...a) => globalThis.fetch(...a),
      random: Math.random,
      baseDelayMs: 1000,
      maxDelayMs: 30_000,
      failuresBeforePolling: 3,
      pollIntervalMs: 5000,
      ...opts,
    };
  }

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.o.onStatus("connecting");
    void this.loop();
  }

  stop(): void {
    this.stopped = true;
    this.abort?.abort();
    clearTimeout(this.sleepTimer);
    this.wake?.();
    this.stopPolling();
    this.o.onStatus("stopped");
  }

  private async loop(): Promise<void> {
    while (!this.stopped) {
      const outcome = await this.connect();
      if (this.stopped) return;
      if (outcome === "unauthorized") {
        this.stop();
        this.o.onUnauthorized();
        return;
      }
      this.failures = outcome === "dropped" ? 1 : this.failures + 1;
      if (this.failures >= this.o.failuresBeforePolling) this.startPolling();
      else this.o.onStatus("reconnecting");
      await this.sleep(this.delay(this.failures));
    }
  }

  /** delay is the jittered backoff before the n-th reconnect (n ≥ 1). */
  private delay(n: number): number {
    const d = Math.min(this.o.maxDelayMs, this.o.baseDelayMs * 2 ** (n - 1));
    return d / 2 + this.o.random() * (d / 2);
  }

  private async connect(): Promise<"dropped" | "failed" | "unauthorized"> {
    const abort = new AbortController();
    this.abort = abort;
    const headers: Record<string, string> = { Accept: "text/event-stream" };
    const token = this.o.token();
    if (token) headers.Authorization = `Bearer ${token}`;
    if (this.lastEventId !== undefined) headers["Last-Event-ID"] = this.lastEventId;
    let res: Response;
    try {
      res = await this.o.fetch(this.o.url, { headers, signal: abort.signal, cache: "no-store" });
    } catch (err) {
      if (!abort.signal.aborted) console.warn("event stream: connect failed", err);
      return "failed";
    }
    if (res.status === 401) return "unauthorized";
    if (!res.ok || !res.body) return "failed";
    this.becameLive();
    const parser = new SSEParser((f) => this.frame(f));
    const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        parser.push(value);
      }
    } catch (err) {
      if (!abort.signal.aborted) console.warn("event stream: dropped", err);
    }
    return "dropped";
  }

  private becameLive(): void {
    this.failures = 0;
    const wasPolling = this.pollTimer !== undefined;
    this.stopPolling();
    this.o.onStatus("live");
    // Without an event id the server starts at its newest event, so whatever happened before this
    // connection (since the page loaded, or during a drop) is never replayed: refetch instead.
    if (wasPolling || this.lastEventId === undefined) this.o.onReset();
  }

  private frame(f: SSEFrame): void {
    if (f.id !== undefined) this.lastEventId = f.id;
    if (f.event === "reset") {
      this.o.onReset();
      return;
    }
    let env: Envelope;
    try {
      env = JSON.parse(f.data) as Envelope;
    } catch (err) {
      console.warn("event stream: an event's data is not JSON; skipped", err);
      return;
    }
    if (!env.event_id || this.seen.has(env.event_id)) return;
    this.seen.add(env.event_id);
    if (this.seen.size > SEEN_MAX) this.seen.delete(this.seen.values().next().value as string);
    this.o.onEvent(env);
  }

  private startPolling(): void {
    this.o.onStatus("polling");
    if (this.pollTimer !== undefined) return;
    this.o.onPoll();
    this.pollTimer = setInterval(() => this.o.onPoll(), this.o.pollIntervalMs);
  }

  private stopPolling(): void {
    clearInterval(this.pollTimer);
    this.pollTimer = undefined;
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      this.wake = resolve;
      this.sleepTimer = setTimeout(resolve, ms);
    });
  }
}
