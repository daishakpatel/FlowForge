---
doc_id: incident-timeout-tuning
title: "Reference: task and workflow timeout tuning"
type: runbook
tags: [incident, timeout, tasks, workflow]
version: 1
---
# Reference: task and workflow timeout tuning

## How timeouts work

- A task's `timeout_seconds` (1 to 86400) bounds one attempt: its `deadline_at` is set when a worker claims it. Time spent `QUEUED` does not count.
- The workflow's `timeout_seconds` bounds the whole run; a run past it fails.
- An attempt past its deadline is `TIMED_OUT` by the timeout loop and is always retryable. A worker that overruns finds its late report rejected.
- Cancelling a run gives running attempts `FF_CANCEL_GRACE` (30 s) before they are force-cancelled.

## Symptoms of a timeout too short

- Many `task.attempt.timed_out` events for one task type, and tasks ending `TIMED_OUT` once their attempts are used up.
- Attempt logs show progress right up to the deadline.

## Symptoms of a timeout too long

- A hung handler holds a worker slot until its deadline, and runs wait.

## Tuning

- Set `timeout_seconds` from the task's observed duration (`flowforge_task_duration_seconds{task_type}`), with headroom for slow dependencies.
- Prefer a shorter timeout plus retries over one long timeout when the handler is idempotent.
- A new timeout needs a new definition version; runs in flight keep theirs.
- See also: Task retry policy, worker unavailable.
