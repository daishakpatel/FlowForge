# Runbook: a workflow run that makes no progress

A run stays `CREATED` or `RUNNING` and none of its tasks moves. A run never hangs forever: its
workflow timeout fails it ([`run-control.md`](../architecture/run-control.md#workflow-timeout)),
but that can be hours away. This runbook finds what the run waits on. A run halted on purpose is
`PAUSED` (resume it) or `NEEDS_ATTENTION` (see [`ai-approvals.md`](ai-approvals.md)).

```sh
KEY=ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc   # the Compose demo's dev-only admin key
API=http://127.0.0.1:8080
RUN=<run id>
```

## Symptoms

- `GET /api/v1/runs/$RUN` stays `CREATED` or `RUNNING`, and the dashboard's task graph shows no
  task changing state.
- Its tasks are `PENDING` with finished dependencies, or `QUEUED` and never claimed, or `RUNNING`
  far beyond their `timeout_seconds`.
- `flowforge_scheduler_queue_depth{queue}` stays above 0 for the run's queue.

## Impact

- The run's output is late; anything waiting on it (a downstream system, an operator) waits too.
- Other runs are unaffected unless they share the cause (no scheduler leader, no worker for a
  queue, a full queue limit).

## Diagnosis

```sh
curl -fsS -H "Authorization: Bearer $KEY" "$API/api/v1/runs/$RUN" | jq '{status, deadline_at}'
curl -fsS -H "Authorization: Bearer $KEY" "$API/api/v1/runs/$RUN/tasks" | jq '.items[] | {task_key, status, queue, attempt_count}'
curl -fsS -H "Authorization: Bearer $KEY" "$API/api/v1/workers" | jq '.items[] | {worker_id, status, queues, active_tasks}'
curl -fsS -H "Authorization: Bearer $KEY" "$API/api/v1/cluster/status"   # scheduler leader, Raft
```

Read the tasks from the top of the graph down; the first one that should have moved names the
cause:

| What you see | Cause | Go to |
|---|---|---|
| Tasks `PENDING` with every dependency finished, the run `CREATED` | No scheduler is leading, so nothing is promoted | [`scheduler-failover.md`](scheduler-failover.md) |
| Tasks `QUEUED`, no `ACTIVE` worker lists their queue | No worker serves that queue | Start one with `FF_WORKER_QUEUES` including it; [`worker-unavailable.md`](worker-unavailable.md) |
| Tasks `QUEUED`, workers serve the queue but all at capacity | Capacity | Add workers, or wait |
| Tasks `PENDING`, others in the same queue hold `FF_QUEUE_LIMITS` | The queue limit | Raise it, or wait ([`scheduler.md`](../architecture/scheduler.md#fairness-and-limits)) |
| Tasks `PENDING`, the run's own `QUEUED`+`RUNNING` count is at `concurrency.max_parallel_tasks` | The run's own limit | Expected; wait |
| A task `RETRY_WAIT` after a failed attempt | Retry backoff (`available_at` in the future) | Wait; [`task-failures.md`](task-failures.md) |
| A task `RUNNING` past its timeout on a worker that is gone | Worker loss not yet recovered | [`worker-unavailable.md`](worker-unavailable.md) |
| A task `PENDING` whose `run_if_expr` errors at run time (a type error, e.g. `<` between a number and a string) | The expression can't be evaluated, so the task never becomes ready ([`scheduler.md`](../architecture/scheduler.md#limitations)) | Cancel the run; fix the expression in a new definition version |
| Tasks `SKIPPED` and the run still `RUNNING` | Never expected: a `run_if` branch should not leave it running | Escalate |

## Mitigation

- Fix the cause the table names. The scheduler picks the run up again on its next tick
  (`FF_SCHED_TICK`, 500 ms), with no manual step.
- If the run should not wait for that: cancel it (`POST /api/v1/runs/$RUN/cancel`, with `force` to
  end running attempts at once) and start a new one, or rerun the failed part once fixed
  (`POST /api/v1/runs/$RUN/rerun`).

## Verification

- The tasks change state again in `GET /api/v1/runs/$RUN/tasks`, and the run reaches a final state.
- `flowforge_scheduler_queue_depth{queue}` falls back toward 0.

## Escalation

Escalate to the scheduler owner when a run stays `RUNNING` with every task final, or with tasks
`PENDING` whose dependencies are all finished while a scheduler leads and no limit applies: the
scheduler should have moved it. Keep the run id, `GET /api/v1/runs/$RUN/tasks` and the leading
scheduler's log.

## Related alerts

None. No alert watches a single run; a stuck run usually comes with `SchedulerNoLeader`
([`scheduler-failover.md`](scheduler-failover.md)) or `WorkerLeaseExpirySpike`
([`worker-unavailable.md`](worker-unavailable.md)) when the cause is shared.
