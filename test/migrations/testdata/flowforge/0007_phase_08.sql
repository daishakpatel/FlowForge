-- Schema 0007 (08.01): a run carrying its creating request's trace context.
INSERT INTO workflow_runs (id, definition_id, status, input, created_by, created_at, trace_context) VALUES
  ('run_fixture0007', 'wf_fixture0001', 'CREATED', '{}', 'admin', '2026-04-01T00:00:00Z', '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01');
