import { useQuery } from "@tanstack/react-query";
import { useId, useState } from "react";
import { useSearchParams } from "react-router";
import {
  api,
  type MarketPipeline,
  type MarketQuality,
  type MarketWindowList,
  type WindowSize,
} from "../../api/client";
import { Bars, Candles, Stat, type Status } from "../../components/Charts/Charts";
import { Empty, ErrorState, Loading, Time } from "../../components/ui";

const REFRESH_MS = 5000;
const STALE_SECONDS = 300; // quality.DefaultThresholds().MaxStaleness
const WORST_N = 10;
const RANGES = { "1 hour": 3600, "6 hours": 6 * 3600, "24 hours": 24 * 3600 } as const;
type Range = keyof typeof RANGES;

const num = new Intl.NumberFormat("en-US", { maximumFractionDigits: 1 });

/**
 * allWindows reads every page of a symbol's windows since from (oldest first, 1000 a page): 24 h of
 * 1m windows is 1440, and stopping after one page would drop the newest hours.
 */
async function allWindows(symbol: string, size: WindowSize, from: string): Promise<MarketWindowList> {
  const items: MarketWindowList["items"] = [];
  let cursor: string | undefined;
  for (let page = 0; page < 10; page++) {
    const r = await api.listMarketWindows(symbol, size, from, cursor);
    items.push(...r.items);
    if (!r.next_cursor) break;
    cursor = r.next_cursor;
  }
  return { items, next_cursor: null };
}

/** freshnessStatus grades a symbol's age against the quality check's staleness limit. */
export function freshnessStatus(seconds: number | null): Status {
  if (seconds == null || seconds > STALE_SECONDS) return "bad";
  return seconds > STALE_SECONDS / 2 ? "warn" : "ok";
}

function age(seconds: number | null): string {
  if (seconds == null) return "no ticks";
  return seconds < 120 ? `${num.format(seconds)} s` : `${num.format(seconds / 60)} min`;
}

/**
 * MarketDataPage shows the stream pipeline (lag per partition, rates, counters, backpressure),
 * freshness per symbol (stalest first), one symbol's OHLCV and its data quality. Every panel
 * refreshes every 5 s unless paused, and fails on its own (a source down answers 503).
 */
export function MarketDataPage() {
  const [paused, setPaused] = useState(false);
  const [params] = useSearchParams(); // ?symbol=&window=: an AI evidence link (07.03)
  const [chosen, setChosen] = useState<string | undefined>(params.get("symbol") ?? undefined);
  const [size, setSize] = useState<WindowSize>(params.get("window") === "5m" ? "5m" : "1m");
  const [range, setRange] = useState<Range>("1 hour");
  const ids = { symbol: useId(), size: useId(), range: useId() };
  const every = paused ? false : REFRESH_MS;

  const pipeline = useQuery({
    queryKey: ["marketdata", "pipeline"],
    queryFn: api.getMarketPipeline,
    refetchInterval: every,
  });
  const freshness = useQuery({
    queryKey: ["marketdata", "freshness", WORST_N],
    queryFn: () => api.getMarketFreshness(WORST_N),
    refetchInterval: every,
  });
  const symbols = useQuery({
    queryKey: ["marketdata", "symbols"],
    queryFn: api.listMarketSymbols,
    refetchInterval: every,
  });
  const symbol = chosen ?? symbols.data?.items[0]?.symbol;
  const since = () => new Date(Date.now() - RANGES[range] * 1000).toISOString();
  const ohlcv = useQuery({
    queryKey: ["marketdata", "ohlcv", symbol, size, range],
    queryFn: () => allWindows(symbol ?? "", size, since()),
    enabled: symbol !== undefined,
    refetchInterval: every,
  });
  const quality = useQuery({
    queryKey: ["marketdata", "quality", symbol, size, range],
    queryFn: () => api.getMarketQuality(symbol ?? "", size, since()),
    enabled: symbol !== undefined,
    refetchInterval: every,
  });

  return (
    <section>
      <div className="heading-row">
        <h1>Market Data</h1>
        <button type="button" className="secondary" onClick={() => setPaused(!paused)} aria-pressed={paused}>
          {paused ? "Resume refresh" : "Pause refresh"}
        </button>
      </div>
      <p className="hint">{paused ? "Refresh paused." : "Refreshes every 5 s."}</p>

      <h2>Pipeline</h2>
      {pipeline.isPending ? (
        <Loading label="Loading the pipeline" />
      ) : pipeline.isError ? (
        <ErrorState error={pipeline.error} onRetry={() => void pipeline.refetch()} />
      ) : (
        <Pipeline p={pipeline.data} />
      )}

      <h2>Freshness</h2>
      {freshness.isPending ? (
        <Loading label="Loading freshness" />
      ) : freshness.isError ? (
        <ErrorState error={freshness.error} onRetry={() => void freshness.refetch()} />
      ) : freshness.data.symbols.length === 0 ? (
        <Empty title="No ticks in the last 24 hours." />
      ) : (
        <>
          <div className="cards">
            <Stat
              label="Newest tick, any symbol"
              value={age(freshness.data.freshness_seconds)}
              status={freshnessStatus(freshness.data.freshness_seconds)}
            />
            <Stat label="Symbols with ticks (24 h)" value={freshness.data.symbol_count} />
          </div>
          <Bars
            label="Freshness per symbol, stalest first"
            max={STALE_SECONDS}
            bars={[...freshness.data.symbols]
              .sort((a, b) => (b.freshness_seconds ?? Infinity) - (a.freshness_seconds ?? Infinity))
              .map((s) => ({
                key: s.symbol,
                label: <code>{s.symbol}</code>,
                value: Math.min(s.freshness_seconds ?? STALE_SECONDS, STALE_SECONDS),
                text: age(s.freshness_seconds),
                status: freshnessStatus(s.freshness_seconds),
              }))}
          />
          <p className="hint">Bars end at the 5 min staleness limit of the quality check.</p>
        </>
      )}

      <h2>Symbol</h2>
      <div className="toolbar">
        <label htmlFor={ids.symbol}>Symbol</label>
        <select id={ids.symbol} value={symbol ?? ""} onChange={(e) => setChosen(e.target.value)}>
          {symbols.data?.items.map((s) => (
            <option key={s.symbol}>{s.symbol}</option>
          ))}
        </select>
        <label htmlFor={ids.size}>Window</label>
        <select id={ids.size} value={size} onChange={(e) => setSize(e.target.value as WindowSize)}>
          <option>1m</option>
          <option>5m</option>
        </select>
        <label htmlFor={ids.range}>Range</label>
        <select id={ids.range} value={range} onChange={(e) => setRange(e.target.value as Range)}>
          {Object.keys(RANGES).map((r) => (
            <option key={r}>{r}</option>
          ))}
        </select>
      </div>
      {symbols.isError ? (
        <ErrorState error={symbols.error} onRetry={() => void symbols.refetch()} />
      ) : symbol === undefined ? (
        symbols.isPending ? (
          <Loading label="Loading symbols" />
        ) : (
          <Empty title="No symbols yet." />
        )
      ) : (
        <>
          <h3>
            {symbol} OHLCV, {size} windows, last {range}
          </h3>
          {ohlcv.isPending ? (
            <Loading label="Loading windows" />
          ) : ohlcv.isError ? (
            <ErrorState error={ohlcv.error} onRetry={() => void ohlcv.refetch()} />
          ) : ohlcv.data.items.length === 0 ? (
            <Empty title="No windows in this range." />
          ) : (
            <>
              <Candles
                label={`${symbol} ${size} OHLCV, ${ohlcv.data.items.length} windows`}
                candles={ohlcv.data.items.map((w) => ({
                  at: w.window_start,
                  open: Number(w.open),
                  high: Number(w.high),
                  low: Number(w.low),
                  close: Number(w.close),
                  volume: w.volume,
                }))}
              />
              <details>
                <summary>Table view</summary>
                <table aria-label={`${symbol} windows`}>
                  <thead>
                    <tr>
                      <th scope="col">Window</th>
                      <th scope="col">Open</th>
                      <th scope="col">High</th>
                      <th scope="col">Low</th>
                      <th scope="col">Close</th>
                      <th scope="col">Volume</th>
                      <th scope="col">Ticks</th>
                      <th scope="col">Status</th>
                    </tr>
                  </thead>
                  <tbody>
                    {ohlcv.data.items.map((w) => (
                      <tr key={w.window_start}>
                        <td>
                          <Time value={w.window_start} />
                        </td>
                        <td>{w.open}</td>
                        <td>{w.high}</td>
                        <td>{w.low}</td>
                        <td>{w.close}</td>
                        <td>{w.volume}</td>
                        <td>{w.event_count}</td>
                        <td>
                          {w.status}
                          {w.anomaly && " · anomaly"}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </details>
            </>
          )}
          <h3>Data quality</h3>
          {quality.isPending ? (
            <Loading label="Checking quality" />
          ) : quality.isError ? (
            <ErrorState error={quality.error} onRetry={() => void quality.refetch()} />
          ) : (
            <Quality q={quality.data} />
          )}
        </>
      )}
    </section>
  );
}

function Pipeline({ p }: { p: MarketPipeline }) {
  const { lag, stats: s, rates } = p; // each is null while its source (Kafka, the processor) is down
  const missing = (what: string) => <p className="hint">{what} unavailable: its source did not answer.</p>;
  return (
    <>
      <div className="cards">
        <Stat
          label="Consumer lag"
          value={lag ? num.format(lag.total) : "—"}
          hint={lag ? `${lag.group} on ${lag.topic}` : "Kafka unavailable"}
        />
        <Stat
          label="Inserted"
          value={rates ? `${num.format(rates.inserted_per_second)}/s` : "—"}
          hint={rates ? `over the last ${rates.interval_seconds} s` : undefined}
        />
        <Stat
          label="Backpressure"
          value={s ? (s.backpressure ? "on" : "off") : "—"}
          status={s ? (s.backpressure ? "bad" : "ok") : undefined}
          hint={s ? `${s.queued_batches} batches queued` : "processor unavailable"}
        />
        <Stat
          label="DB write p95"
          value={p.db_write_p95_seconds == null ? "—" : `${num.format(p.db_write_p95_seconds * 1000)} ms`}
        />
      </div>
      {lag ? (
        <Bars
          label="Consumer lag per partition"
          bars={lag.partitions.map((x) => ({
            key: `partition ${x.partition}`,
            label: `p${x.partition}`,
            value: x.lag,
            text: num.format(x.lag),
          }))}
        />
      ) : (
        missing("Consumer lag")
      )}
      {s ? (
        <dl className="facts counters">
          <dt>Inserted</dt>
          <dd>{num.format(s.inserted)}</dd>
          <dt>Duplicates</dt>
          <dd>
            {num.format(s.duplicates)}
            {rates && ` (${num.format(rates.duplicates_per_second)}/s)`}
          </dd>
          <dt>Dead-lettered</dt>
          <dd>
            {num.format(s.dlq)}
            {rates && ` (${num.format(rates.dlq_per_second)}/s)`}
          </dd>
          <dt>Late, recomputed</dt>
          <dd>{num.format(s.late_recompute)}</dd>
          <dt>Late, dead-lettered</dt>
          <dd>{num.format(s.late_dlq)}</dd>
          <dt>Batch failures</dt>
          <dd>{num.format(s.batch_failures)}</dd>
        </dl>
      ) : (
        missing("Processor counters")
      )}
    </>
  );
}

const SEVERITY_TONE = { critical: "bad", warning: "warn", info: "muted" } as const;

function Quality({ q }: { q: MarketQuality }) {
  return (
    <>
      <p>
        <span className={`badge badge-${q.passed ? "ok" : "bad"}`}>
          <span aria-hidden="true">{q.passed ? "✓" : "✕"}</span> {q.passed ? "Passed" : "Failed"}
        </span>{" "}
        {q.present_windows} of {q.expected_windows} expected windows ({num.format(q.completeness * 100)}%)
      </p>
      {q.findings.length > 0 && (
        <ul className="findings">
          {q.findings.map((f, i) => (
            <li key={`${f.kind}-${f.symbol ?? ""}-${i}`}>
              <span className={`badge badge-${SEVERITY_TONE[f.severity]}`}>{f.severity}</span> <b>{f.kind}</b>
              : {f.message}
            </li>
          ))}
        </ul>
      )}
    </>
  );
}
