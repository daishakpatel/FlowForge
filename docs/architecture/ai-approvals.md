# AI investigations and approvals (task 06.06)

The AI proposes, an operator decides, FlowForge executes (ADR-015, ADR-018). This page covers the
FlowForge side: the `AI_INVESTIGATION` task, how its report becomes approval requests, the
approval state machine and the executor. The AI service itself is in
[ai-service.md](ai-service.md) and [ai-investigation-graph.md](ai-investigation-graph.md); what to
do with a waiting run is in the [runbook](../runbooks/ai-approvals.md).

## The loop

```mermaid
sequenceDiagram
  participant S as Scheduler
  participant W as Worker (AI_INVESTIGATION)
  participant AI as AI service
  participant API as FlowForge API
  participant Op as Operator
  S->>W: a task fails, so the on_failure branch queues AI_INVESTIGATION
  W->>AI: POST /ai/v1/investigations (idempotent id)
  W->>AI: GET /ai/v1/investigations/{id} until finished
  W->>API: CompleteTask(report)
  API->>API: same transaction: store report, one approval per proposal, approval.requested
  S->>S: run → NEEDS_ATTENTION
  Op->>API: POST /api/v1/approvals/{id}/approve
  API->>API: PENDING → APPROVED (approval.decided), execute, → EXECUTED or FAILED (approval.executed)
  API->>S: retry_task: rerun, run RUNNING again
```

## The task

`AI_INVESTIGATION` (`internal/worker/handlers/aiinvestigation`) is registered only on a worker
with `FF_AI_TOKEN`, so a worker that cannot call the AI service never claims one.

- **Input:** the task's config: `question` (required), optional `workflow_name`, `task_id` and
  `time_range`; every other key goes to the AI service as `context`.
- **Idempotency:** `investigation_id` = the first 32 hex of SHA-256 over `run_id|task_id|question`,
  with the AI task's own id. A retried attempt asks for the same investigation and gets the one the
  first attempt started; a rerun is a new task row, so it starts a new investigation.
- **Waiting:** it polls with backoff (1 s doubling to 5 s) until the investigation finishes or the
  task's deadline passes.
- **Errors:** an unreachable service, a 5xx, 429 or 404 is `AI_UNAVAILABLE` and the deadline is
  `AI_TIMEOUT`, both retryable. Any other 4xx is `AI_REQUEST_REJECTED` and a report over 192 KiB
  is `AI_REPORT_TOO_LARGE`, neither retried.
- **A failed investigation** (status `failed`) fails the task with `AI_INVESTIGATION_FAILED`, not
  retried: a retry would ask for the same investigation and get the same failure. The error
  carries the report's summary; the full report stays in the AI service. Rerunning the task
  starts a new investigation.
- **NUL escapes:** `\u0000` in a report becomes `\ufffd`, because Postgres `jsonb` refuses it.

## Storing the report

The worker's result carries the report. In the transaction that completes the task, the worker
API's result hook (`workerapi.ResultHook`, implemented by `approvals.Service.TaskResult`):

1. upserts the report into `investigations` (keyed by the investigation id, so a redelivered
   completion stores nothing new);
2. inserts one `approval_requests` row per proposal the executor can run, keyed by
   `(investigation_id, proposal_index)`, and records `approval.requested` for each new row;
3. replaces the task's result with a slim one: `{investigation_id, status, summary, report_ref,
   approval_ids[], skipped_proposals[]}`. The attempt keeps the full result.

A proposal gets no request when its `action_type` is not on the allow-list (`scale_workers`, or
anything unknown), its risk is not `low`, `medium` or `high`, or it is over 16 KiB; it is listed
in `skipped_proposals` with the reason. A report that does not parse, has an unknown status or more
than 20 proposals is not stored at all; the task still succeeds, with `report_error` in its
result.

## The run's status

An AI investigation diagnoses; it does not remediate. So its success does not "handle" the
failure it ran on (00E §3.4): a run whose unhandled failures were all investigated ends
`NEEDS_ATTENTION`, waiting for an operator, instead of `SUCCEEDED`. If the investigation fails too,
the run is `FAILED` as before.

- **Leaving `NEEDS_ATTENTION`** (00E §3.3): an executed `retry_task` (or any rerun) moves the run
  back to `RUNNING`; a cancel ends it `CANCELLED`. Approving `manual_check` or `none`, rejecting
  or letting requests expire changes nothing for the run: after doing the check, the operator
  reruns or cancels it.
- **A rerun reruns the investigation too:** the rerun replaces a succeeded `AI_INVESTIGATION`
  below the rerun task (03.06 keeps other succeeded descendants), so if the task fails again a
  new investigation runs and makes new proposals; if it succeeds, the investigation is
  `SKIPPED` and the run can succeed.

## Approval states

| From | To | When | Event |
|---|---|---|---|
| — | PENDING | the report is stored | `approval.requested` |
| PENDING | APPROVED | an operator approves | `approval.decided` |
| PENDING | REJECTED | an operator rejects, with a reason | `approval.decided` |
| PENDING | EXPIRED | 24 h pass undecided | `approval.decided` |
| APPROVED | EXECUTED | the executor did it | `approval.executed` |
| APPROVED | FAILED | the executor refused or failed | `approval.executed` |

- **Conditional updates:** every change is `UPDATE … WHERE status = '<from>'` (ADR-020), so two
  operators approving at once execute the action once; the second gets the stored request back.
- **Repeats:** approving an EXECUTED or FAILED request returns it unchanged; rejecting a REJECTED
  one too. Any other decision on a REJECTED or EXPIRED request is 409 `INVALID_STATE`.
- **An interrupted execution** (the API crashed, or a transient error such as a database blip or
  the 30 s deadline) leaves the request `APPROVED`, and the approve answers 503 with
  `Retry-After: 60`. Approving it again once it has been `APPROVED` for over a minute (so no
  execution of it can still be running) claims it with a conditional update and executes it;
  within that minute the request is returned unchanged. The executor's checks make a second
  execution safe: a rerun already done fails its state check, a replay is deduplicated by its
  idempotency key.
- **Expiry** is applied lazily, whenever approvals are listed, read or decided; there is no
  background job.
- **Never retried automatically:** a FAILED execution (the executor refused it) stays FAILED. The
  operator can rerun the task by hand, or ask for a new investigation.
- **Who:** viewers read; operators decide. `ai-readonly` (the AI service's key) gets 403 on every
  `/api/v1` route, so the AI can never approve its own proposals.

## The executor

`approvals.Executor` runs only these actions, each after checking the current state of what it
touches; a failed check changes nothing and the request ends `FAILED` with the reason.

| Action | Params | Checks | Does |
|---|---|---|---|
| `retry_task` | `task_id` | the run is `FAILED` or `NEEDS_ATTENTION` and not being cancelled; the task is in that run, is its current row and is `FAILED` or `TIMED_OUT` | Reruns that task (03.06), actor `approval <id> by <key>` |
| `replay_range` | `from`, `to`, `symbols?` | `from` < `to`, at most 24 h, not in the future | Starts the latest `market-data-replay` workflow with the range, the approval as idempotency key |
| `manual_check`, `none` | — | — | Acknowledged: an operator does it outside FlowForge |

Anything else (`cancel_run` and `escalate`, which the table allows for later) fails without
executing. Kafka retention is checked by the replay task when it starts (`REPLAY_EXPIRED`).
Register the replay workflow once: `flowforgectl workflows create -f workflows/market-data-replay.yaml`.

## Routes

`GET /api/v1/approvals?status=&run_id=&investigation_id=`, `GET /api/v1/approvals/{id}`,
`POST /api/v1/approvals/{id}/approve` `{reason?}`, `POST /api/v1/approvals/{id}/reject`
`{reason}`, `GET /api/v1/investigations?run_id=`, `GET /api/v1/investigations/{id}`. The contract
is in `api/openapi/flowforge.v1.yaml` and 00E §9.

## Limits

- **An interrupted execution waits for an operator:** nothing re-executes an `APPROVED` request
  on its own; approving it again does (above).
- **Execution runs in the API request**, bounded at 30 s and detached from the client, so a client
  that disconnects does not stop it.
- **No operator proxy yet:** `POST /api/v1/investigations` (start an investigation by hand through
  FlowForge, 00E §9) is not built.
