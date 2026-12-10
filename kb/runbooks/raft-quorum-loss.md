---
doc_id: incident-raft-quorum-loss
title: "Incident: Raft quorum loss"
type: runbook
tags: [incident, raft, quorum]
version: 1
---
# Incident: Raft quorum loss

Short incident note. The full procedure is the Raft quorum loss runbook (`docs/runbooks/raft-quorum-loss.md`).

## Symptoms

- `flowforge_raft_is_leader` is 0 on every node and `flowforge_raft_peer_unreachable{peer}` is 1 for the lost peers.
- KV writes and linearizable reads fail with `UNAVAILABLE` / `NO_QUORUM`.
- Schedulers lose leadership, so workflow progress stops; running tasks continue and API reads still work.
- `raft.available` is false in `GET /internal/v1/cluster/status`.

## Likely causes

- Two of the three Raft nodes are down or partitioned from each other.
- A node exits at start with `ErrPeersMismatch`: its data directory belongs to another voter set (escalate).

## Diagnosis

- Count reachable nodes: one node down is not quorum loss, two are.
- Worker leases are not evaluated while there is no leader, so workers are not reported lost spuriously.

## Mitigation

- Restart the lost nodes so a majority (2 of 3) is back; the cluster resumes on its own and nothing committed is lost.
- Schedulers re-elect a leader once quorum returns.
- See also: Scheduler failover, worker unavailable.
