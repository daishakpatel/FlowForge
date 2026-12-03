-- The outbox relay's reads and marks (task 03.07, ADR-009). Rows are written by events.Recorder.

-- name: LockUnpublishedOutbox :many
-- The oldest unpublished rows in id order, row-locked until the relay's transaction ends; rows
-- another transaction holds are skipped (task 03.07 §4). Uses ix_outbox_unpublished.
SELECT * FROM outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT @lim
FOR UPDATE SKIP LOCKED;

-- name: LockUnpublishedOutboxExcept :many
-- LockUnpublishedOutbox without the given keys (task 05.08): the relay leaves out the runs that
-- just failed, so their rows cannot fill every batch. Uses ix_outbox_unpublished.
SELECT * FROM outbox
WHERE published_at IS NULL AND NOT (key = ANY(@keys::text[]))
ORDER BY id
LIMIT @lim
FOR UPDATE SKIP LOCKED;

-- name: MarkOutboxPublished :exec
UPDATE outbox SET published_at = @published_at::timestamptz
WHERE id = ANY(@ids::bigint[]) AND published_at IS NULL;

-- name: OutboxBacklog :one
-- Unpublished rows and the creation time of the oldest (NULL when there are none).
SELECT count(*)::bigint AS backlog, min(created_at)::timestamptz AS oldest
FROM outbox
WHERE published_at IS NULL;

-- name: RecordOutboxFailures :exec
-- Counts one failed publish attempt per row, with its error (task 05.08). The arrays are zipped;
-- rows published meanwhile are left alone.
UPDATE outbox o
SET attempts = o.attempts + 1, permanent_attempts = o.permanent_attempts + f.permanent::int, last_error = f.err
FROM (SELECT unnest(@ids::bigint[]) AS id, unnest(@errors::text[]) AS err, unnest(@permanents::boolean[]) AS permanent) f
WHERE o.id = f.id AND o.published_at IS NULL;

-- name: MarkOutboxDead :exec
-- Rows dead-lettered to the DLQ topic (task 05.08): out of the backlog like published rows, and
-- pruned with them by retention.
UPDATE outbox SET dead_at = @dead_at::timestamptz, published_at = @dead_at::timestamptz
WHERE id = ANY(@ids::bigint[]) AND published_at IS NULL;
