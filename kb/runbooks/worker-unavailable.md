---
doc_id: incident-worker-unavailable
title: "Incident: a worker is unavailable"
type: runbook
tags: [incident, worker, lease]
version: 1
---
# Incident: a worker is unavailable

Short incident note. The full procedure is the worker-unavailable runbook (`docs/runbooks/worker-unavailable.md`).

## Symptoms

- A worker shows `LOST` in `GET /internal/v1/workers`, and `GET /internal/v1/cluster/status` reports fewer live workers than expected.
- Its attempts end `ABANDONED` with error code `WORKER_LOST`, and the tasks get `task.retry_scheduled` events.
- A `worker.lost` event is published for it.

## Likely causes

- The worker process crashed, was killed (OOM) or its container stopped.
- The worker is hung, or cannot reach the API's gRPC port to heartbeat.
- Not a worker problem at all: Raft has no quorum, so leases are not evaluated (see the Raft quorum loss note).

## Diagnosis

- Compare `lease_alive` for the worker in `/internal/v1/workers` with the container's state.
- Read the abandoned attempts' logs (`/internal/v1/attempts/{attempt_id}/logs`) for the last lines before the loss.
- Recovery abandons running attempts within `FF_WORKER_LEASE_TTL` plus two recovery ticks (about 19 s by default).

## Mitigation

- Restart or replace the worker; it registers again with a new lease.
- Abandoned attempts need nothing: they retry under each task's retry policy. Tasks that ran out of attempts end FAILED with `WORKER_LOST`; rerun them if needed (a `retry_task` proposal needs approval).
- A late result from the lost worker is rejected as `STALE_ATTEMPT` by the fencing token, so no task succeeds twice.
- See also: Lease expiry spike, task retry policy, Raft quorum loss.
