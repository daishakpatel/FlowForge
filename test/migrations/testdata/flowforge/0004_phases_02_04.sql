-- Schema 0004, the end of phases 02-04: a finished run with a row in every table of that schema.
INSERT INTO workflow_definitions (id, name, version, definition, created_by, created_at) VALUES
  ('wf_fixture0001', 'fixture-demo', 1, '{"name":"fixture-demo","tasks":[{"id":"a","type":"noop"}]}', 'admin', '2026-01-02T03:04:05Z');
INSERT INTO workflow_runs (id, definition_id, status, input, idempotency_key, created_by, created_at, started_at, completed_at, leader_epoch, version) VALUES
  ('run_fixture0001', 'wf_fixture0001', 'SUCCEEDED', '{"n":1}', 'idem-fixture-1', 'admin', '2026-01-02T03:05:00Z', '2026-01-02T03:05:01Z', '2026-01-02T03:05:09Z', 3, 4);
INSERT INTO workflow_tasks (id, run_id, task_key, task_type, status, input, result, retry_policy, timeout_seconds, attempt_count, created_at, updated_at, version) VALUES
  ('task_fixture0001', 'run_fixture0001', 'a', 'noop', 'SUCCEEDED', '{"n":1}', '{"ok":true}', '{"max_attempts":3,"backoff":"exponential"}', 60, 1, '2026-01-02T03:05:00Z', '2026-01-02T03:05:09Z', 3);
INSERT INTO task_attempts (id, task_id, attempt_number, worker_id, status, fencing_token, idempotency_key, started_at, deadline_at, last_heartbeat_at, finished_at, result) VALUES
  ('att_fixture0001', 'task_fixture0001', 1, 'worker-1', 'SUCCEEDED', 7, 'task_fixture0001:1', '2026-01-02T03:05:02Z', '2026-01-02T03:06:02Z', '2026-01-02T03:05:05Z', '2026-01-02T03:05:08Z', '{"ok":true}');
SELECT setval('attempt_fencing_seq', 7);
INSERT INTO workflow_events (event_id, run_id, task_id, event_type, payload, correlation_id, created_at) VALUES
  ('evt_fixture0001', 'run_fixture0001', 'task_fixture0001', 'task.succeeded', '{"attempt":1}', 'req-fixture-1', '2026-01-02T03:05:08Z');
INSERT INTO outbox (event_id, topic, key, envelope, created_at, published_at) VALUES
  ('evt_fixture0001', 'flowforge.task-events', 'run_fixture0001', '{"event_id":"evt_fixture0001"}', '2026-01-02T03:05:08Z', '2026-01-02T03:05:09Z');
INSERT INTO task_logs (attempt_id, task_id, run_id, ts, level, message, fields) VALUES
  ('att_fixture0001', 'task_fixture0001', 'run_fixture0001', '2026-01-02T03:05:03Z', 'INFO', 'started', '{"step":1}');
INSERT INTO worker_observations (worker_id, status, capacity, active_tasks, task_types, queues, version, first_seen_at, last_seen_at) VALUES
  ('worker-1', 'ACTIVE', 4, 0, '{noop}', '{default}', 'v0.4.0', '2026-01-02T03:00:00Z', '2026-01-02T03:05:09Z');
INSERT INTO api_keys (id, name, role, secret_hash, salt, created_by, created_at) VALUES
  ('fixturekey01', 'ops', 'operator', '\x00112233', '\x44556677', 'bootstrap', '2026-01-02T03:00:00Z');
INSERT INTO audit_log (ts, actor_key_id, actor_role, action, resource_type, resource_id, request_id, details, outcome) VALUES
  ('2026-01-02T03:05:00Z', 'fixturekey01', 'operator', 'run.start', 'run', 'run_fixture0001', 'req-fixture-1', '{}', 'success');
INSERT INTO cron_triggers (id, name, workflow_name, schedule, timezone, input, missed_policy, enabled, next_fire_at, created_by, created_at) VALUES
  ('trg_fixture0001', 'fixture-hourly', 'fixture-demo', '0 * * * *', 'UTC', '{}', 'skip', true, '2026-01-02T04:00:00Z', 'admin', '2026-01-02T03:00:00Z');
INSERT INTO investigations (id, run_id, task_id, question, status, result, created_at) VALUES
  ('inv_fixture0001', 'run_fixture0001', 'task_fixture0001', 'why did it fail?', 'COMPLETED', '{"summary":"x"}', '2026-01-02T03:06:00Z');
INSERT INTO approval_requests (id, run_id, investigation_id, action_type, proposal, risk, status, requested_at, expires_at) VALUES
  ('apr_fixture0001', 'run_fixture0001', 'inv_fixture0001', 'retry_task', '{"task_id":"task_fixture0001"}', 'low', 'PENDING', '2026-01-02T03:06:00Z', '2026-01-03T03:06:00Z');
