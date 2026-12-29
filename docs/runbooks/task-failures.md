# Runbook: task failure rate high, and retry storms

Alert: **TaskFailureRateHigh** (ticket: over 25% of task attempts failed over 15 minutes, with at least 20 attempts in the window, for 5 minutes). It is the workers' view (`flowforge_worker_task_outcomes_total`), so retried attempts count each time. Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- **FlowForge / Workers:** "Task outcomes" shows `failed` rising.
- **FlowForge / Workflows:** more runs `FAILED` or `NEEDS_ATTENTION`; the AI copilot opens investigations for them.
- **A retry storm:** `flowforge_tasks_retried_total` climbs fast, many tasks sit in `RETRY_WAIT` with an
  `available_at` in the future, and a shared dependency (a database, an HTTP service) sees a wave
  of requests every few seconds.

## Impact

Workflows fail or wait for retries. When one cause fails many tasks (a dependency down), every workflow using it is affected.

In a retry storm the retries themselves load the failing dependency and can keep it down. Each
task backs off exponentially (`initial_delay_ms` × `multiplier`^(attempt−1), capped at
`max_delay_ms`, with ± `jitter`; [`recovery.md`](../architecture/recovery.md)) and stops at
`max_attempts`, so a storm ends by itself, but a policy with a short cap, no jitter or many attempts
keeps the waves large and synchronized.

## Diagnosis

```bash
KEY=ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc   # the Compose demo's dev-only admin key
curl -fsS -H "Authorization: Bearer $KEY" "http://127.0.0.1:8080/api/v1/runs?status=FAILED&limit=20"
curl -fsS -H "Authorization: Bearer $KEY" http://127.0.0.1:8080/api/v1/runs/<run_id>/tasks   # error_code per task
```

- **One error code dominates** (e.g. `HTTP_5XX`, `TIMEOUT`): a shared dependency; fix it, then rerun.
- **One workflow dominates:** its definition or input changed; read its latest version.
- **`WORKER_LOST` / `ABANDONED`:** workers are dying, not tasks failing ([`worker-unavailable.md`](worker-unavailable.md)).
- The AI report on a failed run (dashboard, run page) usually names the cause with evidence.
- **A retry storm:** count the waiting retries per task type and queue:
  ```bash
  docker compose --profile full exec postgres psql -U flowforge -c \
    "SELECT task_type, queue_name, count(*), min(available_at), max(attempt_count) FROM workflow_tasks
     WHERE status = 'RETRY_WAIT' GROUP BY 1, 2 ORDER BY 3 DESC;"
  ```
  Read the retry policy of the definitions involved (`GET /api/v1/workflows/{id}`): a short
  `max_delay_ms`, `jitter` 0 or a large `max_attempts` explains the waves.

## Mitigation

1. **In a retry storm, stop the retries first:** pause the affected runs
   (`POST /api/v1/runs/{id}/pause`). The scheduler then requeues none of their retries, while
   attempts already running finish normally. The workflow deadline keeps running while paused.
   Resume them (`POST /api/v1/runs/{id}/resume`) once the dependency is back; a queue-wide cap
   (`FF_QUEUE_LIMITS`) also bounds how many run at once.
2. Fix the cause (dependency, definition, input). For a storm, give the definition a retry policy
   with jitter and a longer `max_delay_ms` in its next version.
3. Rerun the affected runs: `POST /api/v1/runs/{id}/rerun`, or approve the AI's `retry_task` proposals.

## Verification

The failed share drops under 25% and the alert resolves; reruns succeed. After a storm,
`flowforge_tasks_retried_total` grows at its usual rate again and the `RETRY_WAIT` query above
returns few rows.

## Escalation

Escalate to the owner of the failing workflow, or of the dependency, with the error codes and a run id.

## Related alerts

- **TaskFailureRateHigh** (ticket, after 5m): More than 25% of task attempts failed over 15 minutes

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
