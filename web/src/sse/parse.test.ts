import { SSEParser, type SSEFrame } from "./parse";

function feed(...chunks: string[]): SSEFrame[] {
  const out: SSEFrame[] = [];
  const p = new SSEParser((f) => out.push(f));
  for (const c of chunks) p.push(c);
  return out;
}

describe("SSEParser", () => {
  it("dispatches a frame on a blank line with its id, event and data", () => {
    expect(feed('id: 7\nevent: run.started\ndata: {"a":1}\n\n')).toEqual([
      { id: "7", event: "run.started", data: '{"a":1}' },
    ]);
  });

  it("joins frames split across chunks, and CRLF line ends", () => {
    expect(feed("id: 1\r\nevent: x\r\nda", "ta: hel", "lo\r\n\r\n")).toEqual([
      { id: "1", event: "x", data: "hello" },
    ]);
  });

  it("joins multi-line data with newlines and ignores comments and unknown fields", () => {
    expect(feed(": keep-alive\n\ndata: a\ndata: b\nfoo: bar\n\n")).toEqual([
      { id: undefined, event: "message", data: "a\nb" },
    ]);
  });

  it("drops a frame without data", () => {
    expect(feed("id: 3\n\nevent: y\ndata: z\n\n")).toEqual([{ id: undefined, event: "y", data: "z" }]);
  });

  it("strips only one leading space after the colon", () => {
    expect(feed("data:  two\n\n")).toEqual([{ id: undefined, event: "message", data: " two" }]);
  });
});
