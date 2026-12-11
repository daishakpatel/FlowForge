-- AI reports and approval requests (task 06.06, 00E §2 investigations and approval_requests).
-- A status changes only by a conditional UPDATE … WHERE status = <from> (ADR-020).

-- name: UpsertInvestigation :one
-- Stores an AI_INVESTIGATION task's report. Idempotent by id: a second store of the same
-- investigation (a retried attempt, a re-sent completion) keeps the first row.
INSERT INTO investigations (id, run_id, task_id, question, status, result, completed_at)
VALUES (@id, @run_id, @task_id, @question, @status, @result, @completed_at)
ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id
RETURNING *;

-- name: GetInvestigation :one
SELECT * FROM investigations WHERE id = @id LIMIT 1;

-- name: ListInvestigations :many
-- Keyset page ordered (created_at DESC, id DESC), optionally one run's; NULL cursor: first page.
SELECT * FROM investigations
WHERE (sqlc.narg(run_id)::text IS NULL OR run_id = sqlc.narg(run_id)::text)
  AND (sqlc.narg(cursor_created_at)::timestamptz IS NULL
       OR (created_at, id) < (sqlc.narg(cursor_created_at)::timestamptz, sqlc.narg(cursor_id)::text))
ORDER BY created_at DESC, id DESC
LIMIT @lim;

-- name: InsertApproval :one
-- One row per (investigation_id, proposal_index); no row when it exists already, so reprocessing a
-- report creates no duplicate and emits no second approval.requested.
INSERT INTO approval_requests (id, run_id, investigation_id, proposal_index, action_type, proposal, risk, expires_at, requested_by)
VALUES (@id, @run_id, @investigation_id, @proposal_index, @action_type, @proposal, @risk, @expires_at, @requested_by)
ON CONFLICT (investigation_id, proposal_index) DO NOTHING
RETURNING *;

-- name: GetApproval :one
SELECT * FROM approval_requests WHERE id = @id LIMIT 1;

-- name: ListApprovals :many
-- Keyset page ordered (requested_at DESC, id DESC), optionally by status, run and investigation.
SELECT * FROM approval_requests
WHERE (sqlc.narg(status)::text IS NULL OR status = sqlc.narg(status)::text)
  AND (sqlc.narg(run_id)::text IS NULL OR run_id = sqlc.narg(run_id)::text)
  AND (sqlc.narg(investigation_id)::text IS NULL OR investigation_id = sqlc.narg(investigation_id)::text)
  AND (sqlc.narg(cursor_requested_at)::timestamptz IS NULL
       OR (requested_at, id) < (sqlc.narg(cursor_requested_at)::timestamptz, sqlc.narg(cursor_id)::text))
ORDER BY requested_at DESC, id DESC
LIMIT @lim;

-- name: DecideApproval :one
-- PENDING → APPROVED or REJECTED, only while unexpired at @now. No row: it was not PENDING, or
-- it expired (the caller reads it to tell which).
UPDATE approval_requests SET status = @status, decided_at = @now::timestamptz, decided_by = @decided_by,
                             decision_reason = sqlc.narg(decision_reason)
WHERE id = @id AND status = 'PENDING' AND expires_at > @now::timestamptz
RETURNING *;

-- name: ReclaimApproval :one
-- An APPROVED row whose execution was cut short (decided before @cutoff and never finished: the
-- API crashed, or a transient error) is claimed for execution again; one caller wins. No row: it
-- is not APPROVED, or its execution may still be running.
UPDATE approval_requests SET decided_at = @now::timestamptz
WHERE id = @id AND status = 'APPROVED' AND decided_at < @cutoff::timestamptz
RETURNING *;

-- name: ExpireApprovals :many
-- PENDING rows past their expiry at @now become EXPIRED (lazily, when approvals are read or
-- decided); at most @lim per call.
UPDATE approval_requests SET status = 'EXPIRED', decided_at = @now::timestamptz
WHERE id IN (SELECT a.id FROM approval_requests a
             WHERE a.status = 'PENDING' AND a.expires_at <= @now::timestamptz
             ORDER BY a.expires_at LIMIT @lim FOR UPDATE SKIP LOCKED)
RETURNING *;

-- name: FinishApproval :one
-- APPROVED → EXECUTED or FAILED with the executor's result. No row when it is not APPROVED.
UPDATE approval_requests SET status = @status, executed_at = @now::timestamptz, execution_result = @execution_result
WHERE id = @id AND status = 'APPROVED'
RETURNING *;
