-- 0007_trace_context.sql: copied verbatim from 00E §2; change the schema only with a new migration.
-- Task 08.01: the W3C traceparent of the request that created a run, so the scheduler can link
-- to it and the worker can continue it (via the lease) long after that request ended. Additive.
-- +goose Up
ALTER TABLE workflow_runs ADD COLUMN trace_context text;   -- task 08.01: W3C traceparent of the creating request

-- +goose Down
-- Forward-only (00C §9): no down migration. Tests get a fresh database instead.
