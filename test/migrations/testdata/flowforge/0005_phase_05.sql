-- Schema 0005 (05.08): an outbox row that was retried and dead-lettered.
INSERT INTO outbox (event_id, topic, key, envelope, created_at, published_at, attempts, permanent_attempts, last_error, dead_at) VALUES
  ('evt_fixture0005', 'flowforge.workflow-events', 'run_fixture0001', '{"event_id":"evt_fixture0005"}', '2026-02-01T00:00:00Z', '2026-02-01T00:01:00Z', 5, 5, 'record too large', '2026-02-01T00:01:00Z');
