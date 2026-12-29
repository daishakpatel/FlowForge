-- Schema 0006 (05.06): a window marked for recomputation.
INSERT INTO market_dirty_windows (symbol, window_size, window_start) VALUES
  ('BETA', '1m', date_trunc('minute', now()) - interval '50 minutes');
