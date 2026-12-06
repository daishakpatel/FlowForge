-- Market-data analytics reads (task 05.09): the /marketdata API, the monitors and the quality
-- check. Read-only; the API runs them on a pool with default_transaction_read_only.

-- name: ListAggregates :many
-- One symbol's windows of one size in [from_time, to_time), oldest first. Uses the primary key
-- (symbol, window_size, window_start); the time bounds prune hypertable chunks.
SELECT symbol, window_size, window_start, open, high, low, close, volume, vwap, event_count,
       moving_avg, volatility, anomaly, status, version
FROM market_aggregates
WHERE symbol = @symbol AND window_size = @window_size
  AND window_start >= @from_time AND window_start < @to_time
ORDER BY window_start
LIMIT @lim;

-- name: ListSymbols :many
-- The symbols with a 1m window since since, and the start of each one's latest.
SELECT symbol, max(window_start)::timestamptz AS latest_window
FROM market_aggregates
WHERE window_size = '1m' AND window_start >= @since
GROUP BY symbol
ORDER BY symbol
LIMIT @lim;

-- name: LatestTicks :many
-- Each symbol's latest tick since since, by symbol (freshness). A GROUP BY would read every tick
-- of the period; this skips through ix_ticks_symbol_time instead, one probe per symbol to find
-- it and one for its latest tick. The bound keeps the probes to recent, uncompressed chunks.
WITH RECURSIVE syms(symbol) AS (
  (SELECT t.symbol FROM market_ticks t WHERE t.event_time >= @since ORDER BY t.symbol LIMIT 1)
  UNION ALL
  SELECT (SELECT t.symbol FROM market_ticks t
          WHERE t.symbol > s.symbol AND t.event_time >= @since ORDER BY t.symbol LIMIT 1)
  FROM syms s WHERE s.symbol IS NOT NULL
)
SELECT s.symbol::text AS symbol, l.latest::timestamptz AS latest
FROM syms s
CROSS JOIN LATERAL (SELECT max(t.event_time) AS latest FROM market_ticks t
                    WHERE t.symbol = s.symbol AND t.event_time >= @since) l
WHERE s.symbol IS NOT NULL
ORDER BY s.symbol
LIMIT @lim;

-- name: LatestTicksOf :many
-- The latest tick since since of each of the given symbols that has one (the quality check).
SELECT s.symbol::text AS symbol, l.latest::timestamptz AS latest
FROM unnest(@symbols::text[]) AS s(symbol)
CROSS JOIN LATERAL (SELECT max(t.event_time) AS latest FROM market_ticks t
                    WHERE t.symbol = s.symbol AND t.event_time >= @since::timestamptz) l
WHERE l.latest IS NOT NULL;

-- name: QualityWindows :many
-- The windows of the given symbols and size in [from_time, to_time) (the quality check).
SELECT symbol, window_start, event_count, anomaly
FROM market_aggregates
WHERE symbol = ANY(@symbols::text[]) AND window_size = @window_size
  AND window_start >= @from_time AND window_start < @to_time
ORDER BY symbol, window_start
LIMIT @lim;
