-- Aggregator queries (task 05.05): the dirty set, the window recompute and the guarded upsert.
-- docs/architecture/stream-aggregation.md.

-- name: MarkDirty :exec
-- Adds windows to the dirty set, or gives an already dirty one a new generation. The keys must be
-- distinct within one call (ON CONFLICT cannot touch a row twice).
INSERT INTO market_dirty_windows (symbol, window_size, window_start)
SELECT unnest(@symbols::text[]), unnest(@window_sizes::text[]), unnest(@window_starts::timestamptz[])
ON CONFLICT (symbol, window_size, window_start) DO UPDATE SET generation = nextval('market_dirty_generation');

-- name: ListDirty :many
-- The oldest marks first.
SELECT symbol, window_size, window_start, generation
FROM market_dirty_windows
ORDER BY generation
LIMIT @max_rows;

-- name: ClearDirty :execrows
-- Removes the marks a cycle recomputed, unless they were marked again since (a new generation).
DELETE FROM market_dirty_windows d
USING (SELECT unnest(@symbols::text[]) AS symbol, unnest(@window_sizes::text[]) AS window_size,
              unnest(@window_starts::timestamptz[]) AS window_start, unnest(@generations::bigint[]) AS generation) c
WHERE d.symbol = c.symbol AND d.window_size = c.window_size AND d.window_start = c.window_start
  AND d.generation = c.generation;

-- name: CountDirty :one
-- The dirty set's size, counted up to cap (the backpressure threshold) only.
SELECT count(*) FROM (SELECT 1 FROM market_dirty_windows LIMIT @cap) d;

-- name: FinalizableWindows :many
-- Open windows whose symbol's latest stored tick is at least allowed_lateness past their end:
-- closed, but not yet recomputed as final because no tick touched them since. A window whose
-- ticks retention removed (0004) is skipped: it cannot be recomputed, and would come back forever.
SELECT a.symbol, a.window_size, a.window_start
FROM market_aggregates a
WHERE a.status = 'open'
  AND a.window_start + CASE a.window_size WHEN '1m' THEN interval '1 minute' ELSE interval '5 minutes' END
      <= (SELECT t.event_time FROM market_ticks t WHERE t.symbol = a.symbol ORDER BY t.event_time DESC LIMIT 1)
         - make_interval(secs => @allowed_lateness_seconds::float8)
  AND EXISTS (SELECT 1 FROM market_ticks t
              WHERE t.symbol = a.symbol AND t.event_time >= a.window_start
                AND t.event_time < a.window_start + CASE a.window_size WHEN '1m' THEN interval '1 minute' ELSE interval '5 minutes' END)
ORDER BY a.window_start
LIMIT @max_rows;

-- name: WindowTicks :many
-- One window's stored ticks (index ix_ticks_symbol_time). max_ticks bounds memory; a window that
-- reaches it is an error, not a silent truncation.
SELECT event_id, event_time, price, size, source, sequence
FROM market_ticks
WHERE symbol = @symbol AND event_time >= @window_start AND event_time < @window_end
ORDER BY event_time
LIMIT @max_ticks;

-- name: LatestTickTime :one
-- The symbol's latest stored event time: its watermark is this minus the allowed lateness.
SELECT event_time FROM market_ticks WHERE symbol = @symbol ORDER BY event_time DESC LIMIT 1;

-- name: GetAggregate :one
SELECT symbol, window_size, window_start, open, high, low, close, volume, vwap, event_count, moving_avg,
       volatility, anomaly, status, version, input_hash, last_updated_at
FROM market_aggregates
WHERE symbol = @symbol AND window_size = @window_size AND window_start = @window_start
LIMIT 1;

-- name: PreviousFinalCloses :many
-- The closes of the n final windows before window_start, newest first (the indicators' history).
SELECT close
FROM market_aggregates
WHERE symbol = @symbol AND window_size = @window_size AND window_start < @window_start AND status = 'final'
ORDER BY window_start DESC
LIMIT @n;

-- name: UpsertAggregate :one
-- Writes the window only when something computed differs (ADR-011's input_hash guard, extended to
-- the status and the indicators, which change without the ticks changing); then version + 1. No row
-- comes back when nothing differed.
INSERT INTO market_aggregates (symbol, window_size, window_start, open, high, low, close, volume, vwap,
                               event_count, moving_avg, volatility, anomaly, status, input_hash, last_updated_at)
VALUES (@symbol, @window_size, @window_start, @open, @high, @low, @close, @volume, @vwap,
        @event_count, @moving_avg, @volatility, @anomaly, @status, @input_hash, @last_updated_at)
ON CONFLICT (symbol, window_size, window_start) DO UPDATE
SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
    volume = EXCLUDED.volume, vwap = EXCLUDED.vwap, event_count = EXCLUDED.event_count,
    moving_avg = EXCLUDED.moving_avg, volatility = EXCLUDED.volatility, anomaly = EXCLUDED.anomaly,
    status = EXCLUDED.status, input_hash = EXCLUDED.input_hash, last_updated_at = EXCLUDED.last_updated_at,
    version = market_aggregates.version + 1
WHERE (market_aggregates.open, market_aggregates.high, market_aggregates.low, market_aggregates.close,
       market_aggregates.volume, market_aggregates.vwap, market_aggregates.event_count,
       market_aggregates.moving_avg, market_aggregates.volatility, market_aggregates.anomaly,
       market_aggregates.status, market_aggregates.input_hash)
      IS DISTINCT FROM
      (EXCLUDED.open, EXCLUDED.high, EXCLUDED.low, EXCLUDED.close, EXCLUDED.volume, EXCLUDED.vwap,
       EXCLUDED.event_count, EXCLUDED.moving_avg, EXCLUDED.volatility, EXCLUDED.anomaly,
       EXCLUDED.status, EXCLUDED.input_hash)
RETURNING version;

-- name: LaterWindows :many
-- The next n stored windows after window_start: the ones whose indicators read its close.
SELECT window_start
FROM market_aggregates
WHERE symbol = @symbol AND window_size = @window_size AND window_start > @window_start
ORDER BY window_start
LIMIT @n;
