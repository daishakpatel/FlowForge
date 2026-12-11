-- 0006_ai_approvals.sql: copied verbatim from 00E §2; change the schema only with a new migration.
-- Task 06.06: an AI report's proposals become approval_requests rows, once each. The executor's
-- allow-list adds manual_check and none (acknowledged only); proposal_index ties a row to its
-- proposal in investigations.result, so reprocessing a report creates no duplicate. Additive.
-- +goose Up
ALTER TABLE approval_requests                        -- task 06.06: AI proposals awaiting a decision
  DROP CONSTRAINT approval_requests_action_type_check,
  ADD CONSTRAINT approval_requests_action_type_check
    CHECK (action_type IN ('retry_task','replay_range','manual_check','none','cancel_run','escalate')),
  ADD COLUMN proposal_index integer NOT NULL DEFAULT 0 CHECK (proposal_index >= 0),
  ADD COLUMN requested_by   text    NOT NULL DEFAULT 'ai',
  ADD CONSTRAINT approval_requests_proposal_key UNIQUE (investigation_id, proposal_index);
CREATE INDEX approval_requests_status_idx ON approval_requests (status, requested_at DESC, id DESC);
CREATE INDEX approval_requests_run_idx ON approval_requests (run_id);
CREATE INDEX investigations_run_idx ON investigations (run_id, created_at DESC);

-- +goose Down
-- Forward-only (00C §9): no down migration. Tests get a fresh database instead.
