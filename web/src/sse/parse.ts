/** One dispatched server-sent event. `event` is "message" when the frame names none. */
export interface SSEFrame {
  id: string | undefined;
  event: string;
  data: string;
}

/**
 * SSEParser turns a text/event-stream byte stream, pushed in arbitrary chunks, into frames, as the
 * WHATWG event-stream rules describe: fields `id`, `event`, `data` (repeated lines joined by "\n"),
 * comments (":") and unknown fields ignored, a frame dispatched on a blank line and only if it has
 * data. EventSource cannot send an Authorization header, so the dashboard reads the stream with
 * fetch and parses it here.
 */
export class SSEParser {
  private buf = "";
  private id: string | undefined;
  private event = "";
  private data: string[] = [];

  constructor(private readonly onFrame: (f: SSEFrame) => void) {}

  push(chunk: string): void {
    this.buf += chunk;
    let nl: number;
    while ((nl = this.buf.search(/\r\n|\n|\r/)) >= 0) {
      // A lone "\r" at the end may be the first half of "\r\n": wait for the next chunk.
      if (this.buf[nl] === "\r" && nl === this.buf.length - 1) break;
      const line = this.buf.slice(0, nl);
      this.buf = this.buf.slice(nl + (this.buf.startsWith("\r\n", nl) ? 2 : 1));
      this.line(line);
    }
  }

  private line(line: string): void {
    if (line === "") {
      if (this.data.length > 0)
        this.onFrame({ id: this.id, event: this.event || "message", data: this.data.join("\n") });
      this.id = undefined;
      this.event = "";
      this.data = [];
      return;
    }
    if (line.startsWith(":")) return;
    const colon = line.indexOf(":");
    const field = colon < 0 ? line : line.slice(0, colon);
    let value = colon < 0 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    if (field === "data") this.data.push(value);
    else if (field === "event") this.event = value;
    else if (field === "id" && !value.includes("\0")) this.id = value;
  }
}
