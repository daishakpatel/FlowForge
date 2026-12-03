-- 0005_outbox_attempts.sql: copied verbatim from 00E §2; change the schema only with a new migration.
-- Task 05.08: the relay counts each outbox row's failed publish attempts and dead-letters a row
-- that keeps failing permanently. Additive (defaulted or nullable columns; metadata-only in PG 11+).
-- +goose Up
ALTER TABLE outbox                                   -- task 05.08: publish attempts and dead letters
  ADD COLUMN attempts           integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  ADD COLUMN permanent_attempts integer NOT NULL DEFAULT 0 CHECK (permanent_attempts >= 0), -- of those, the permanent ones
  ADD COLUMN last_error         text,
  ADD COLUMN dead_at            timestamptz;                 -- dead-lettered to flowforge.dlq; published_at is set too

-- +goose Down
-- Forward-only (00C §9): no down migration. Tests get a fresh database instead.
