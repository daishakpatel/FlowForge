-- Schema 0008 (09.01), the v1.0.0 release schema: an API key with its last use recorded.
INSERT INTO api_keys (id, name, role, secret_hash, salt, created_by, created_at, last_used_at) VALUES
  ('fixturekey08', 'ci', 'viewer', '\x8899aabb', '\xccddeeff', 'admin', '2026-05-01T00:00:00Z', '2026-05-02T00:00:00Z');
