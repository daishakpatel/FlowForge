-- Schema 0006 (06.06): an AI proposal awaiting a decision, with its index and the new action type.
INSERT INTO approval_requests (id, run_id, investigation_id, action_type, proposal, risk, status, requested_at, expires_at, proposal_index, requested_by) VALUES
  ('apr_fixture0006', 'run_fixture0001', 'inv_fixture0001', 'manual_check', '{"note":"look at the feed"}', 'low', 'PENDING', '2026-03-01T00:00:00Z', '2026-03-02T00:00:00Z', 1, 'ai');
