# Market-data API, pipeline monitoring and quality check

Market-data analytics and pipeline health in the REST API (task 05.09, FR-KAFKA-14/16), the monitors behind it, and the data-quality check of the `market-data-quality-check` task. The OpenAPI spec (`api/openapi/flowforge.v1.yaml`) is the contract; roles are `00E` §9.

Code: `internal/api/rest/marketdata.go`, `internal/stream/monitor` (lag, freshness, the pipeline view, the gauges), `internal/stream/quality`, the processor's `/stats` (`cmd/flowforge-processor`), queries in `internal/persistence/mdqueries/analytics.sql`.

```mermaid
flowchart LR
  ui[Dashboard / AI tools] -->|/api/v1 or /internal/v1 /marketdata/*| api[flowforge-api]
  api -->|read-only pool| ts[(TimescaleDB)]
  api -->|admin: offsets| kafka[(Kafka)]
  api -->|GET /stats| proc[flowforge-processor]
  proc -->|/metrics: flowforge_stream_lag, _freshness_seconds| prom[(Prometheus)]
```

## Routes

| Route | Returns |
|---|---|
| `GET /api/v1/marketdata/ohlcv?symbol=&window=1m\|5m&from=&to=&limit=&cursor=` | One symbol's windows, oldest first; prices as exact decimal strings |
| `GET /api/v1/marketdata/symbols` | Symbols with a 1m window in the last 7 days, and each one's latest window |
| `GET /api/v1/marketdata/freshness?top=` | `now − max(event_time)` overall, and the `top` stalest symbols |
| `GET /api/v1/marketdata/lag` | The live group's (`FF_STREAM_GROUP`) lag on `market.ticks`, per partition |
| `GET /api/v1/marketdata/pipeline` | Lag, the processor's counters, rates and DB-write p95 |

- **Roles:** viewer on `/api/v1`; `ai-readonly` (and only it) on `/internal/v1/marketdata/*`, which returns the same data in the internal envelope with evidence refs ([internal read API](internal-read-api.md), 06.02).
- **Limits:**

  | | `/api/v1` | `/internal/v1` |
  |---|---|---|
  | `ohlcv` rows per page (default / max) | 500 / 1000 | 100 / 200 |
  | `ohlcv` time range | 7 days | 24 hours |
  | `freshness` `top` (default / max) | 20 / 100 | 10 / 20 |
  | `symbols` | 1000 | 200 |

  A larger `limit` or `top` is clamped. A bad symbol, window or time, an empty or too long range, or a bad cursor is `400 INVALID_ARGUMENT`.
- **Paging:** `ohlcv` returns `next_cursor` when more windows follow; pass it back as `cursor` with the same query. Give explicit `from` and `to` when paging: the defaults move with the clock, so a cursor can fall outside them (400).
- **`symbols` is not paged:** it lists at most 1000 symbols (200 internally), by name; more are cut off.
- **Defaults:** `window=1m`, `to=now`, `from=to−1h`.
- **Sources down:** `ohlcv`, `symbols`, `freshness` and `lag` answer `503 UNAVAILABLE` with `Retry-After: 2`. `pipeline` answers 200 with the missing parts `null`, so it works while Kafka or the processor is down.
- **Caching:** lag, freshness and the processor's counters are cached for 2 s, to protect Kafka and the database.
- **Read-only:** the API reads TimescaleDB through a pool with `default_transaction_read_only=on`, and only through sqlc queries. Nothing dials at startup: the API starts while TimescaleDB or Kafka is down.

## The numbers

- **Lag** = end offset − committed offset per partition, from Kafka. A partition with no commit counts from its log start (`committed_offset: null`).
- **Freshness** reads each symbol's latest tick of the last 24 h (at most 10,000 symbols, by name), skipping through the `(symbol, event_time)` index: two index probes per symbol, not a scan of the day's ticks. A symbol silent for longer is not listed. Every TimescaleDB read is bounded by a 2 s timeout.
- **Pipeline:** the processor serves `GET /stats` on `FF_PROCESSOR_HTTP_ADDR` (its counters, queued batches, backpressure, and the DB-write histogram, cumulative since it started). The API keeps the two latest samples. **Rates** and **`db_write_p95_seconds`** cover the interval between them, not the processor's lifetime. The p95 is interpolated within a histogram bucket, as `histogram_quantile` does. Both are `null` until a second sample exists, and zero after a processor restart (its counters went down).
- **Prometheus** (the processor, refreshed every 15 s):
  - `flowforge_stream_lag{partition}`;
  - `flowforge_stream_freshness_seconds{symbol}`: per symbol only while at most 50 are seen (`00E` §11.1). The overall freshness is always there as `symbol="all"`.

  A source that fails drops its series rather than leaving a stale value. Every stream metric name is pinned by `TestStreamMetricNames_Golden`.

## Quality check

`quality.Check(spec, inputs) Report` is pure. `quality.Load(ctx, db, spec)` reads its inputs: the stored windows, and each symbol's latest tick. The caller adds the pipeline counts (`Counts`, from `/stats`) or leaves them nil.

| Finding | Severity | When (default thresholds) |
|---|---|---|
| `completeness` | critical | present ÷ expected windows < 0.8 |
| `gap` | warning | ≥ 2 consecutive missing windows of a symbol |
| `staleness` | critical | a symbol's latest tick older than 5 min (only while the market is open) |
| `anomalies` | info | more than 0 anomalous windows of a symbol |
| `dlq_ratio` | critical | DLQ ÷ records read > 1 % |
| `duplicate_ratio` | warning | duplicates ÷ records read > 5 % |

- **Expected windows** come from the range and the trading hours (`Days`, and `[Open, Close)` UTC; empty means always). A closed market expects none and is never stale.
- **Pass or fail:** `Report.Passed` is false when any finding is critical.
- **Limits:** a spec covers at most 7 days.

## Limitations

- **Freshness lookback:** a symbol silent for over 24 h drops out of freshness rather than showing as very stale. The quality check reports it as `staleness` (no tick).
- **Rates need two samples:** after an API restart, the first `pipeline` call has none.
- **One processor:** `FF_PROCESSOR_STATS_URL` names a single processor. With several, the view shows one.
- **The symbol guard** counts the symbols seen, not a configured universe; none is configured anywhere.
