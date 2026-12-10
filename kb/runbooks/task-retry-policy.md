---
doc_id: incident-task-retry-policy
title: "Reference: task retry policy and retry storms"
type: runbook
tags: [incident, retry, tasks, workflow]
version: 1
---
# Reference: task retry policy and retry storms

## How retries work

- Each task's `retry` policy has `max_attempts` (1 to 20), `strategy` (`fixed` or `exponential`), `initial_delay_ms`, `max_delay_ms`, `multiplier`, `jitter` and `non_retryable_errors`.
- A failed attempt retries (`RETRY_WAIT`, event `task.retry_scheduled`) when it is retryable, its error code is not in `non_retryable_errors`, and attempts are left. Otherwise the task is `FAILED`.
- Timed-out and abandoned attempts are always retryable. With no attempts left, a timed-out task ends `TIMED_OUT` and an abandoned one `FAILED` with `WORKER_LOST`.
- Abandoned attempts count against `max_attempts`.
- The delay after attempt n is `min(max_delay, initial_delay × multiplier^(n−1))`, plus or minus `jitter`. From 1 s ×2 capped at 60 s: 1, 2, 4, 8, 16, 32, 60 s.

## Symptoms of a retry storm

- `flowforge_tasks_retried_total` rises quickly and many tasks sit in `RETRY_WAIT`.
- The same error code repeats in the attempt logs.

## Diagnosis

- A permanent error retried as if it were transient: its code belongs in `non_retryable_errors`.
- A dependency outage: every task of one type fails at once.

## Mitigation

- Fix the dependency; tasks requeue by themselves when their delay passes.
- Rerun a failed task with `POST /api/v1/runs/{id}/rerun` (operator) or an approved `retry_task` proposal.
- See also: Timeout tuning, worker unavailable.
