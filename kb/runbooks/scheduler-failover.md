---
doc_id: incident-scheduler-failover
title: "Incident: scheduler failover or no scheduler leader"
type: runbook
tags: [incident, scheduler, leader, raft]
version: 1
---
# Incident: scheduler failover or no scheduler leader

Short incident note. The full procedure is the scheduler-failover runbook (`docs/runbooks/scheduler-failover.md`).

## Symptoms

- New runs stay `CREATED` or tasks stay `READY`, and nothing is queued.
- `flowforge_scheduler_is_leader` is 0 on every scheduler, or `GET /internal/v1/cluster/status` shows no `leader_id`.
- `scheduler.leader_changed` events appear, each with a higher epoch.

## Likely causes

- The leader died; a new leader is elected once its lease expires (`FF_LEADER_TTL` 10 s plus `FF_LEADER_RENEW` 3 s by default).
- Raft has no quorum, so no leader can be elected.
- Postgres is unreachable, so no scheduler can activate its epoch (fencing needs Postgres).
- A scheduler restarting with `STALE_EPOCH` is being deposed repeatedly: clock problems or CPU starvation on its host.

## Diagnosis

- `GET /internal/v1/cluster/status`: scheduler leader and epoch, Raft availability, live workers.
- Scheduler logs mentioning `activate epoch` or Raft errors.
- A gap of up to about 15 s after a leader froze mid-transaction is expected.

## Mitigation

- Make sure at least one scheduler runs; restore Raft quorum or Postgres first if either is down.
- Never lower `cluster_state.epoch` or edit the leader key while any scheduler may run.
- See also: Raft quorum loss, DB latency.
