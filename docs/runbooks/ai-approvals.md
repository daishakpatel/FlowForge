# Runbook: a run waiting on AI proposals

A run is `NEEDS_ATTENTION` after an `AI_INVESTIGATION` task succeeded on its failure (task 06.06,
[ai-approvals.md](../architecture/ai-approvals.md)).

Alert (08.03): **ApprovalsPendingTooLong** (ticket: an approval request has waited over 2 hours
for a decision; `flowforge_approvals_oldest_pending_age_seconds`). See
[`alerting.md`](../architecture/alerting.md).

## 1. Read the report

```sh
curl -s -H "Authorization: Bearer $KEY" "$API/api/v1/investigations?run_id=$RUN" | jq '.items[0].result | {status, summary, hypotheses, proposals}'
```

Check the evidence the report cites (`observed_facts[].evidence_ref`) against the run itself:
`GET /api/v1/runs/$RUN/tasks` and the failed attempt's logs. The report is advice, not fact.

## 2. Decide each proposal

```sh
curl -s -H "Authorization: Bearer $KEY" "$API/api/v1/approvals?run_id=$RUN&status=PENDING" | jq '.items[] | {id, action_type, risk, proposal}'
# approve (operator): executes at once; the answer says EXECUTED or FAILED and why
curl -s -X POST -H "Authorization: Bearer $KEY" -d '{"reason":"worker crash; a retry is safe"}' "$API/api/v1/approvals/$ID/approve"
# or reject, with a reason
curl -s -X POST -H "Authorization: Bearer $KEY" -d '{"reason":"the input is wrong, not the worker"}' "$API/api/v1/approvals/$ID/reject"
```

Requests expire after 24 h undecided. Approving `manual_check` or `none` only records the decision: do the check, then rerun (`POST /api/v1/runs/$RUN/rerun`) or cancel the run, which otherwise stays `NEEDS_ATTENTION`.

An approve that answers **503** (the API restarted, or the database blipped mid-execution) left the request `APPROVED` and did nothing it recorded; approve it again after a minute (`Retry-After`) and it executes then.

## 3. When an approval ends FAILED

`execution_result.error` says why; nothing was changed. Common causes:

- **The run moved on:** someone reran it already, or it was cancelled. Look at the run.
- **`market-data-replay` is not registered:** `flowforgectl workflows create -f workflows/market-data-replay.yaml`, then start the replay by hand.
- **The range is over 24 h:** replay it in parts by hand ([market-data-replay.md](market-data-replay.md)).

A FAILED approval is never retried. Act by hand (`POST /api/v1/runs/$RUN/rerun`) if the proposal
still makes sense.

## 4. When the investigation itself failed

The run is `FAILED` and the task's error says why: `AI_UNAVAILABLE` (check the `ai-ops` service and
`FF_AI_URL`), `AI_TIMEOUT` (the investigation outlived the task; raise its `timeout_seconds`) or
`AI_REQUEST_REJECTED` (usually a wrong `FF_AI_TOKEN`) or `AI_INVESTIGATION_FAILED` (the AI service could not finish it, often its model provider; its summary is in the error and the full report at `GET /ai/v1/investigations/<id>`). Rerun the investigation task once fixed: a rerun starts a new investigation.
