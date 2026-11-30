-- Market-data queries (TimescaleDB `marketdata`, task 05.04), compiled by sqlc into
-- internal/persistence/mdsqlc. The schema is migrations/marketdata.

-- name: InsertTicks :execrows
-- One statement for a whole batch: the arrays are zipped row by row. Duplicates of (event_id,
-- event_time) are skipped (ADR-011); the row count is how many were new.
INSERT INTO market_ticks (event_time, symbol, event_id, price, size, source, sequence, ingested_at,
                          kafka_partition, kafka_offset, late, raw)
SELECT unnest(@event_times::timestamptz[]), unnest(@symbols::text[]), unnest(@event_ids::text[]),
       unnest(@prices::numeric[]), unnest(@sizes::numeric[]), unnest(@sources::text[]),
       unnest(@sequences::bigint[]), unnest(@ingested_ats::timestamptz[]), unnest(@partitions::int[]),
       unnest(@offsets::bigint[]), unnest(@lates::boolean[]), unnest(@raws::jsonb[])
ON CONFLICT (event_id, event_time) DO NOTHING;

-- name: UpsertIngestState :exec
-- Never moves a partition's offset or latest event time backwards (a replayed batch is older).
INSERT INTO market_ingest_state (consumer_group, topic, partition, last_offset, max_event_time, updated_at)
VALUES (@consumer_group, @topic, @partition, @last_offset, @max_event_time, now())
ON CONFLICT (consumer_group, topic, partition) DO UPDATE
SET last_offset    = GREATEST(market_ingest_state.last_offset, EXCLUDED.last_offset),
    max_event_time = GREATEST(market_ingest_state.max_event_time, EXCLUDED.max_event_time),
    updated_at     = now();

-- name: ListIngestState :many
-- Every partition's stored offset and latest event time, read before each batch (watermarks and
-- the offsets already durable). A topic has at most a few hundred partitions.
SELECT partition, last_offset, max_event_time
FROM market_ingest_state
WHERE consumer_group = @consumer_group AND topic = @topic
ORDER BY partition
LIMIT 1024;
