# Runbook: a run waiting on AI proposals, or an AI investigation that failed

A run is `NEEDS_ATTENTION` after an `AI_INVESTIGATION` task succeeded on its failure (task 06.06,
[ai-approvals.md](../architecture/ai-approvals.md)): the AI service proposed recovery actions, and
FlowForge executes none of them until an operator approves it (ADR-016). This runbook also covers
the investigation task itself failing (master spec §13's *ai-investigation-failure*).

Alert (08.03): **ApprovalsPendingTooLong** (ticket: an approval request has waited over 2 hours
for a decision; `flowforge_approvals_oldest_pending_age_seconds`). See
[`alerting.md`](../architecture/alerting.md).

The commands below use the Compose demo's dev-only admin key; in another deployment use an
`operator` key:

```sh
KEY=ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc
API=http://127.0.0.1:8080
RUN=<run id>
```

## Symptoms

- The run is `NEEDS_ATTENTION` in `GET /api/v1/runs/$RUN` and on the dashboard's run page, with
  an AI report attached.
- `GET /api/v1/approvals?status=PENDING` lists requests for it, and
  `flowforge_approvals_pending` is above 0.
- Or, for a failed investigation: the run is `FAILED` and its `AI_INVESTIGATION` task's error code
  is one of `AI_UNAVAILABLE`, `AI_TIMEOUT`, `AI_REQUEST_REJECTED`, `AI_INVESTIGATION_FAILED`.

## Impact

- **The run is halted** until each proposal is decided, or the run is rerun or cancelled by hand.
  Nothing else waits on it: other runs are scheduled as usual.
- **Requests expire after 24 h** undecided, and the run then stays `NEEDS_ATTENTION`.
- **A failed investigation costs only the advice:** the run's own failure stands, and recovery is
  the operator's, as it would be without the AI service.

## Diagnosis

Read the report, then check the evidence it cites (`observed_facts[].evidence_ref`) against the
run itself: `GET /api/v1/runs/$RUN/tasks` and the failed attempt's logs. The report is advice,
not fact.

```sh
curl -s -H "Authorization: Bearer $KEY" "$API/api/v1/investigations?run_id=$RUN" | jq '.items[0].result | {status, summary, hypotheses, proposals}'
curl -s -H "Authorization: Bearer $KEY" "$API/api/v1/approvals?run_id=$RUN&status=PENDING" | jq '.items[] | {id, action_type, risk, proposal}'
```

When the investigation failed, its task's error says why:

- `AI_UNAVAILABLE`: the `ai-ops` service is down or `FF_AI_URL` is wrong. See
  [`ai-service-down.md`](ai-service-down.md).
- `AI_TIMEOUT`: the investigation outlived the task; raise the task's `timeout_seconds`.
- `AI_REQUEST_REJECTED`: usually a wrong `FF_AI_TOKEN`.
- `AI_INVESTIGATION_FAILED`: the AI service could not finish it, often because of its model
  provider; the summary is in the error and the full report at `GET /ai/v1/investigations/<id>`.

## Mitigation

1. **Decide each proposal** (operator role):
   ```sh
   # approve: executes at once; the answer says EXECUTED or FAILED and why
   curl -s -X POST -H "Authorization: Bearer $KEY" -d '{"reason":"worker crash; a retry is safe"}' "$API/api/v1/approvals/$ID/approve"
   # or reject, with a reason
   curl -s -X POST -H "Authorization: Bearer $KEY" -d '{"reason":"the input is wrong, not the worker"}' "$API/api/v1/approvals/$ID/reject"
   ```
   Approving `manual_check` or `none` only records the decision: do the check, then rerun
   (`POST /api/v1/runs/$RUN/rerun`) or cancel the run.
2. **An approve that answers 503** (the API restarted, or the database blipped mid-execution) left
   the request `APPROVED` and did nothing it recorded; approve it again after `Retry-After` and it
   executes then.
3. **An approval that ended `FAILED`** changed nothing; `execution_result.error` says why. It is
   never retried: act by hand (`POST /api/v1/runs/$RUN/rerun`) if the proposal still makes sense.
   Common causes:
   - the run moved on: someone reran it already, or it was cancelled;
   - `market-data-replay` is not registered:
     `flowforgectl workflows create -f workflows/market-data-replay.yaml`, then start the replay by
     hand;
   - the range is over 24 h: replay it in parts by hand ([market-data-replay.md](market-data-replay.md)).
4. **A failed investigation:** fix its cause (above), then rerun the investigation task; a rerun
   starts a new investigation.

## Verification

- Each request is `EXECUTED` or `REJECTED` in `GET /api/v1/approvals?run_id=$RUN`.
- The run left `NEEDS_ATTENTION`: `RUNNING` again after an executed rerun, or `CANCELLED`.
- `flowforge_approvals_oldest_pending_age_seconds` is back under 2 hours, and the alert resolves.

## Escalation

Escalate to the AI service owner when investigations fail repeatedly with
`AI_INVESTIGATION_FAILED` while the service is up, or when reports cite evidence the run does not
have; keep the investigation id and its report. Escalate to the API owner when an approval of an
action the run allows ends `FAILED` for a reason that is not one of those above.

## Related alerts

- **ApprovalsPendingTooLong** (ticket, after 5m): An approval request has waited over 2 hours for a decision

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
