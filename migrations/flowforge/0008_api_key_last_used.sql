-- 0008_api_key_last_used.sql: copied verbatim from 00E §2; change the schema only with a new migration.
-- Task 09.01: when each API key last authenticated, for rotation and stale-key review
-- (GET /api/v1/api-keys, flowforgectl api-keys list). Additive.
-- +goose Up
ALTER TABLE api_keys ADD COLUMN last_used_at timestamptz;   -- task 09.01: last successful authentication (± 1 min)

-- +goose Down
-- Forward-only (00C §9): no down migration. Tests get a fresh database instead.
