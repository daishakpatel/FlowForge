# Runbook: Raft commit lag

Alert: **RaftCommitLag** (ticket: a Raft node's applied index is over 1000 entries behind the highest commit index for 2 minutes). The cluster still commits with the other two nodes; the lagging node is one failure away from mattering. Alert catalogue: [`alerting.md`](../architecture/alerting.md); Raft: [`raft-node.md`](../architecture/raft-node.md), [`raft-operations.md`](../architecture/raft-operations.md).

## Symptoms

- **FlowForge / Raft:** one node's applied index flat or falling behind the commit index.
- `flowforge_raft_apply_duration_seconds` high on that node, or `flowforge_raft_peer_unreachable{peer=…}` = 1 on the leader for it.

## Impact

None while a majority keeps up. If another node fails, the cluster waits for the slow node: writes and leases slow down or stop ([`raft-quorum-loss.md`](raft-quorum-loss.md)).

## Diagnosis

```bash
curl -fsS 'http://127.0.0.1:9090/api/v1/query?query=flowforge_raft_commit_index-flowforge_raft_applied_index'   # lag per node
docker compose --profile raft logs --tail=100 raft-3      # the lagging node
docker stats --no-stream flowforge-raft-1-1 flowforge-raft-2-1 flowforge-raft-3-1   # disk or CPU starvation
```

- **Applied flat, commit rising:** the state machine is stuck or the disk is slow (fsync).
- **Both flat on that node:** it does not receive entries (network); the leader shows it unreachable.
- **Catching up after a restart:** expected; it receives a snapshot and catches up.

## Mitigation

1. Network: restore the node's connectivity.
2. Slow disk: move its volume to faster storage, or restart it so it catches up from a snapshot.
3. Stuck: restart the node (`docker compose --profile raft restart raft-3`); its data is on its volume.

## Verification

The applied index meets the commit index and the alert resolves.

## Escalation

A node that cannot catch up after a restart: escalate with its logs and the three nodes' `/metrics`.

## Related alerts

- **RaftCommitLag** (ticket, after 2m): A Raft node's applied index is more than 1000 entries behind the cluster's commit index

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
