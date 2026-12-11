import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { configureApi, type LogLine } from "../../api/client";
import { attempt } from "../../test/fixtures";
import { LogViewer } from "./LogViewer";
import { VirtualList } from "./VirtualList";

const line = (id: number, message = `line ${id}`, level: LogLine["level"] = "INFO"): LogLine => ({
  id,
  attempt_id: "att_1",
  ts: "2026-12-01T10:00:00Z",
  level,
  message,
});

/** serveLogs answers GET …/logs from pages keyed by after_id ("" for none) and records each after_id. */
function serveLogs(pages: Record<string, { items: LogLine[]; next_cursor: string | null }>) {
  const asked: string[] = [];
  configureApi({
    token: () => "ff_key",
    fetch: (input) => {
      const after = new URL(String(input), "http://localhost").searchParams.get("after_id") ?? "";
      asked.push(after);
      const page = pages[after] ?? { items: [], next_cursor: null };
      return Promise.resolve(new Response(JSON.stringify(page), { status: 200 }));
    },
  });
  return asked;
}

function renderViewer(running: boolean) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const a = attempt({ id: "att_1", attempt_number: 1, status: running ? "RUNNING" : "SUCCEEDED" });
  render(
    <QueryClientProvider client={qc}>
      <LogViewer runId="run_1" attempts={[a]} pollMs={20} />
    </QueryClientProvider>,
  );
}

describe("LogViewer", () => {
  it("loads every page of a finished attempt, following next_cursor", async () => {
    const asked = serveLogs({
      "": { items: [line(1), line(2)], next_cursor: "2" },
      "2": { items: [line(3), line(4)], next_cursor: "4" },
      "4": { items: [line(5)], next_cursor: null },
    });
    renderViewer(false);
    expect(await screen.findByText("line 5")).toBeInTheDocument();
    expect(screen.getByText("line 1")).toBeInTheDocument();
    expect(asked).toEqual(["", "2", "4"]);
    expect(screen.getByText("5 lines")).toBeInTheDocument();
  });

  it("polls a running attempt for lines after the last one it has", async () => {
    const pages: Record<string, { items: LogLine[]; next_cursor: string | null }> = {
      "": { items: [line(1)], next_cursor: null },
    };
    const asked = serveLogs(pages);
    renderViewer(true);
    expect(await screen.findByText("line 1")).toBeInTheDocument();
    pages["1"] = { items: [line(2, "a new line")], next_cursor: null };
    expect(await screen.findByText("a new line")).toBeInTheDocument();
    expect(asked.slice(0, 2)).toEqual(["", "1"]);
  });

  it("marks a line the API cut at 8 KiB", async () => {
    serveLogs({ "": { items: [line(1, "x".repeat(20) + "…[truncated]")], next_cursor: null } });
    renderViewer(false);
    expect(await screen.findByText("truncated")).toBeInTheDocument();
  });

  it("filters by minimum level and by text", async () => {
    serveLogs({
      "": {
        items: [line(1, "starting", "DEBUG"), line(2, "disk almost full", "WARN"), line(3, "boom", "ERROR")],
        next_cursor: null,
      },
    });
    renderViewer(false);
    await screen.findByText("boom");
    await userEvent.selectOptions(screen.getByLabelText("Level"), "WARN");
    expect(screen.queryByText("starting")).not.toBeInTheDocument();
    expect(screen.getByText("boom")).toBeInTheDocument();
    await userEvent.type(screen.getByLabelText("Search"), "disk");
    expect(screen.queryByText("boom")).not.toBeInTheDocument();
    expect(screen.getByText("disk almost full")).toBeInTheDocument();
    expect(screen.getByText("3 lines, 1 shown")).toBeInTheDocument();
  });
});

describe("VirtualList", () => {
  it("renders only the rows in view of a 50,000-line log, and follows the scroll", () => {
    render(
      <VirtualList
        count={50_000}
        rowHeight={20}
        height={400}
        label="Log"
        renderRow={(i) => <span>row {i}</span>}
      />,
    );
    const rows = () => screen.getAllByText(/^row \d+$/);
    expect(rows().length).toBeLessThan(60);
    expect(screen.getByText("row 0")).toBeInTheDocument();
    const log = screen.getByRole("log", { name: "Log" });
    fireEvent.scroll(log, { target: { scrollTop: 20 * 40_000 } });
    expect(screen.getByText("row 40000")).toBeInTheDocument();
    expect(screen.queryByText("row 0")).not.toBeInTheDocument();
    expect(rows().length).toBeLessThan(60);
  });
});
