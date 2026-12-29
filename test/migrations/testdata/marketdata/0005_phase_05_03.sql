-- Schema 0005 (05.03): a tick kept with its raw payload.
INSERT INTO market_ticks (event_time, symbol, event_id, price, size, source, ingested_at, raw) VALUES
  (date_trunc('minute', now()) - interval '50 minutes', 'BETA', 'tick-fixture-5', 20.5, 1, 'synthetic', date_trunc('minute', now()), '{"symbol":"BETA","price":20.5}');
