-- 0006_dirty_windows.sql (task 05.05): the aggregator's dirty set, the windows whose stored ticks
-- changed and must be recomputed (docs/architecture/stream-aggregation.md). It is a table, not
-- memory, so a window marked before the processor commits its offsets survives a crash.
-- generation orders marks and lets a drain delete only what it recomputed: a window marked
-- again meanwhile gets a new generation and stays.
-- Rollback: forward-only (00C §9).
-- +goose Up
CREATE SEQUENCE market_dirty_generation;

CREATE TABLE market_dirty_windows (
  symbol       text NOT NULL,
  window_size  text NOT NULL CHECK (window_size IN ('1m', '5m')),
  window_start timestamptz NOT NULL,
  generation   bigint NOT NULL DEFAULT nextval('market_dirty_generation'),
  PRIMARY KEY (symbol, window_size, window_start)
);
CREATE INDEX ix_dirty_windows_generation ON market_dirty_windows (generation);

-- The open windows, which the aggregator finalizes once their symbol's latest tick passes them.
CREATE INDEX ix_aggregates_open ON market_aggregates (window_start) WHERE status = 'open';

-- +goose Down
-- Forward-only (00C §9): no down migration. Tests get a fresh database instead.
