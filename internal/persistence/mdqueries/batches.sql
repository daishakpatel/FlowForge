-- Market-data workflow queries (task 05.10): the GENERATE_TICKS batch marker and the aggregate
-- digest's read.

-- name: ClaimTickBatch :one
-- Records batch_id with spec, or returns the existing row unchanged: the first attempt's spec
-- wins, so every attempt generates the same ticks.
INSERT INTO market_tick_batches (batch_id, spec) VALUES (@batch_id, @spec)
ON CONFLICT (batch_id) DO UPDATE SET batch_id = EXCLUDED.batch_id
RETURNING batch_id, spec, status, summary;

-- name: MarkTickBatchPublished :exec
UPDATE market_tick_batches SET status = 'published', summary = @summary, published_at = now()
WHERE batch_id = @batch_id;

-- name: DigestWindows :many
-- The stored windows of the given symbols in [from_time, to_time), both sizes (the digest).
SELECT symbol, window_size, window_start, open, high, low, close, volume, vwap, event_count
FROM market_aggregates
WHERE symbol = ANY(@symbols::text[]) AND window_start >= @from_time AND window_start < @to_time
ORDER BY symbol, window_size, window_start
LIMIT @lim;
