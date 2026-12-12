# Runbook: task failure rate high

Alert: **TaskFailureRateHigh** (ticket: over 25% of task attempts failed over 15 minutes, with at least 20 attempts in the window, for 5 minutes). It is the workers' view (`flowforge_worker_task_outcomes_total`), so retried attempts count each time. Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- **FlowForge / Workers:** "Task outcomes" shows `failed` rising.
- **FlowForge / Workflows:** more runs `FAILED` or `NEEDS_ATTENTION`; the AI copilot opens investigations for them.

## Impact

Workflows fail or wait for retries. When one cause fails many tasks (a dependency down), every workflow using it is affected.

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

## Mitigation

1. Fix the cause (dependency, definition, input).
2. Rerun the affected runs: `POST /api/v1/runs/{id}/rerun`, or approve the AI's `retry_task` proposals.

## Verification

The failed share drops under 25% and the alert resolves; reruns succeed.

## Escalation

Escalate to the owner of the failing workflow, or of the dependency, with the error codes and a run id.
