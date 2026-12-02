-- Replay job queries (task 05.07): market_replay_jobs, the bounded replays' lifecycle.
-- internal/stream/replay; docs/runbooks/market-data-replay.md.

-- name: CreateReplayJob :execrows
-- The id is the idempotency key: a second submit of the same id inserts nothing (0 rows), and the
-- caller reads the existing job.
INSERT INTO market_replay_jobs (id, mode, spec)
VALUES (@id, @mode, @spec)
ON CONFLICT (id) DO NOTHING;

-- name: GetReplayJob :one
SELECT id, mode, spec, status, progress, events_read, events_written, error, created_at,
       started_at, finished_at, updated_at
FROM market_replay_jobs
WHERE id = @id
LIMIT 1;

-- name: TransitionReplayJob :execrows
-- Moves a job to status only from one of the allowed statuses (ADR-020; replay.sources), with its
-- latest progress and counters. 0 rows: the job was not in an allowed status (e.g. cancelled).
-- error is kept when the new one is null, so a cancel's reason survives.
UPDATE market_replay_jobs
SET status         = @status,
    progress       = @progress,
    events_read    = @events_read,
    events_written = @events_written,
    error          = COALESCE(sqlc.narg(error), error),
    started_at     = CASE WHEN @status::text = 'running' THEN now() ELSE started_at END,
    finished_at    = CASE WHEN @status::text IN ('succeeded', 'failed', 'cancelled') THEN now() ELSE finished_at END,
    updated_at     = now()
WHERE id = @id AND status = ANY(@from_statuses::text[]);

-- name: CancelReplayJob :execrows
-- Cancels a pending or running job; its runner notices and stops. Progress and counters stay.
UPDATE market_replay_jobs
SET status = 'cancelled', error = COALESCE(error, @reason), finished_at = now(), updated_at = now()
WHERE id = @id AND status IN ('pending', 'running');

-- name: DeleteIngestStateOfGroup :exec
-- A finished replay's watermark rows (its own group, flowforge-replay-<id>): never read again.
-- The primary key's prefix (consumer_group) serves the WHERE.
DELETE FROM market_ingest_state WHERE consumer_group = @consumer_group;

-- name: UpdateReplayProgress :execrows
-- Saves a running job's progress (its durable per-partition positions) and counters. 0 rows: the
-- job is no longer running (cancelled), and the runner stops.
UPDATE market_replay_jobs
SET progress = @progress, events_read = @events_read, events_written = @events_written, updated_at = now()
WHERE id = @id AND status = 'running';
