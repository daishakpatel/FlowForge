-- 0007_tick_batches.sql (task 05.10): one row per GENERATE_TICKS batch, so the workflow task is
-- idempotent by batch_id (docs/architecture/marketdata-workflow.md). The first attempt stores the
-- resolved spec (its start time included); every later attempt reuses it, so a retry regenerates
-- the same ticks and event ids, and a batch already published is not published again.
-- Rollback: forward-only (00C §9).
-- +goose Up
CREATE TABLE market_tick_batches (
  batch_id     text PRIMARY KEY,
  spec         jsonb NOT NULL,
  status       text NOT NULL DEFAULT 'publishing' CHECK (status IN ('publishing', 'published')),
  summary      jsonb,                      -- the producer's counts, once published
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);

-- +goose Down
-- Forward-only (00C §9): no down migration. Tests get a fresh database instead.
