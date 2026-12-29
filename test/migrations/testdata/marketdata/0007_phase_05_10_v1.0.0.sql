-- Schema 0007 (05.10), the v1.0.0 release schema: a published tick batch.
INSERT INTO market_tick_batches (batch_id, spec, status, summary, created_at, published_at) VALUES
  ('batch-fixture-1', '{"symbols":["ACME"],"events":2}', 'published', '{"sent":2}', '2026-05-01T00:00:00Z', '2026-05-01T00:00:05Z');
