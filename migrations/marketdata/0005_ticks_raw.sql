-- 0005_ticks_raw.sql (task 05.04): the original record value, kept only when the processor runs with
-- FF_STREAM_KEEP_RAW=true, for debugging. Nullable without a default, so adding it rewrites nothing
-- and is allowed on the compressed hypertable.
-- Rollback: forward-only (00C §9).
-- +goose Up
ALTER TABLE market_ticks ADD COLUMN raw jsonb;

-- +goose Down
-- Forward-only (00C §9): no down migration. Tests get a fresh database instead.
