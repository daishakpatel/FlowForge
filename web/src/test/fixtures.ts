import type { Attempt, Task } from "../api/client";

/** task is a complete Task row for tests; override only what a test is about. */
export function task(p: Partial<Task> & Pick<Task, "task_key">): Task {
  return {
    id: `task_${p.task_key}`,
    run_id: "run_1",
    task_type: "noop",
    queue: "default",
    status: "PENDING",
    depends_on: [],
    run_if: "on_success",
    config: {},
    retry_policy: { max_attempts: 1 },
    timeout_seconds: 60,
    attempt_count: 0,
    available_at: "2026-12-01T10:00:00Z",
    created_at: "2026-12-01T10:00:00Z",
    updated_at: "2026-12-01T10:00:00Z",
    version: 1,
    ...p,
  };
}

/** attempt is a complete Attempt row for tests. */
export function attempt(p: Partial<Attempt> & Pick<Attempt, "attempt_number">): Attempt {
  return {
    id: `att_${p.attempt_number}`,
    task_id: "task_a",
    status: "SUCCEEDED",
    started_at: "2026-12-01T10:00:00Z",
    deadline_at: "2026-12-01T10:01:00Z",
    ...p,
  };
}
