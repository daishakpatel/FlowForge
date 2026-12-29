-- Schema 0004 (05.02): ticks, a final aggregate, an ingest position and a replay job. Times are an
-- hour ago: within the compression (2 days) and retention (14 days) policies, so no background job
-- touches them during the test.
INSERT INTO market_ticks (event_time, symbol, event_id, price, size, source, sequence, ingested_at, kafka_partition, kafka_offset, late) VALUES
  (date_trunc('minute', now()) - interval '1 hour', 'ACME', 'tick-fixture-1', 101.25, 10, 'synthetic', 1, date_trunc('minute', now()), 0, 41, false),
  (date_trunc('minute', now()) - interval '1 hour' + interval '30 seconds', 'ACME', 'tick-fixture-2', 101.75, 5, 'synthetic', 2, date_trunc('minute', now()), 0, 42, true);
INSERT INTO market_aggregates (symbol, window_size, window_start, open, high, low, close, volume, vwap, event_count, moving_avg, volatility, anomaly, status, version, input_hash, last_updated_at) VALUES
  ('ACME', '1m', date_trunc('minute', now()) - interval '1 hour', 101.25, 101.75, 101.25, 101.75, 15, 101.4166, 2, NULL, NULL, false, 'final', 2, 'sha256-fixture', date_trunc('minute', now()));
INSERT INTO market_ingest_state (consumer_group, topic, partition, last_offset, max_event_time, updated_at) VALUES
  ('marketdata-processor', 'market.ticks', 0, 42, date_trunc('minute', now()) - interval '1 hour', date_trunc('minute', now()));
INSERT INTO market_replay_jobs (id, mode, spec, status, progress, events_read, events_written, created_at, finished_at, updated_at) VALUES
  ('rpl_fixture0001', 'offset', '{"from":0}', 'succeeded', '{"0":42}', 42, 2, '2026-01-02T03:00:00Z', '2026-01-02T03:01:00Z', '2026-01-02T03:01:00Z');
