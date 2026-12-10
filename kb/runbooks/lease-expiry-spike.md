---
doc_id: incident-lease-expiry-spike
title: "Incident: worker lease expiry spike"
type: runbook
tags: [incident, lease, worker, raft]
version: 1
---
# Incident: worker lease expiry spike

## Symptoms

- `flowforge_worker_lease_expired_total` jumps: several workers lose their leases at once.
- Many attempts end `ABANDONED` with `WORKER_LOST` and retry elsewhere.
- `flowforge_worker_lease_renewal_failures_total` rising on the API means the API could not renew leases in Raft.

## Likely causes

- Workers miss heartbeats: CPU starvation or long pauses on their hosts, or the network between workers and the API. A heartbeat every `FF_WORKER_HEARTBEAT` (5 s) keeps a lease of `FF_WORKER_LEASE_TTL` (15 s).
- The API is overloaded or restarting, so heartbeats do not arrive.
- Raft write latency (`flowforge_raft_write_duration_seconds`) delays lease renewals.

## Diagnosis

- Many workers at once points to the API, the network or Raft; one worker points to that worker.
- During Raft quorum loss leases are not evaluated at all, so a spike can follow right after quorum returns.

## Mitigation

- Fix the common cause; workers register again and abandoned attempts retry under their policies.
- Raise `FF_WORKER_LEASE_TTL` only if pauses are expected and short: a longer TTL delays recovery from real failures. In raft mode it must stay at least 3 s.
- See also: Worker unavailable, Raft quorum loss, task retry policy.
