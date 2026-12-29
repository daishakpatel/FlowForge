# Runbooks

One runbook per failure an operator meets. Each has the same sections: **Symptoms**, **Impact**,
**Diagnosis** (exact commands), **Mitigation**, **Verification**, **Escalation** and **Related
alerts**. `TestRunbooks_Complete` (`internal/obs/dashboards`) fails when a section is missing or
when a runbook's related alerts differ from the alerts whose `runbook_url` names it, and
`TestAlertRules` fails when an alert names no runbook. The runbooks are also the AI copilot's
knowledge base (`kb/sources.yaml`).

The commands assume the Compose stack (`make demo` or `make stack-up`) with its dev-only admin key;
elsewhere use an `operator` key and your own addresses.

| Situation | Runbook | Alerts that link here |
|---|---|---|
| A service or instance is down | [`service-down.md`](service-down.md) | ServiceDown, InstanceDown |
| Worker unavailable (died, hung, cut off) | [`worker-unavailable.md`](worker-unavailable.md) | WorkerLeaseExpirySpike |
| Scheduler failover, no leader, leadership flapping | [`scheduler-failover.md`](scheduler-failover.md) | SchedulerNoLeader, SchedulerLeaderFlapping |
| Raft quorum loss, no Raft leader | [`raft-quorum-loss.md`](raft-quorum-loss.md) | RaftQuorumLost, RaftNoLeader |
| A Raft node falling behind | [`raft-commit-lag.md`](raft-commit-lag.md) | RaftCommitLag |
| A workflow run that makes no progress | [`stuck-workflow.md`](stuck-workflow.md) | — |
| Task failure rate high, retry storms | [`task-failures.md`](task-failures.md) | TaskFailureRateHigh |
| Outbox backlog | [`outbox-backlog.md`](outbox-backlog.md) | OutboxBacklogGrowing, OutboxOldestAgeHigh |
| Kafka broker outage | [`kafka-broker-outage.md`](kafka-broker-outage.md) | — (shows as the outbox and stale-data alerts) |
| Kafka consumer lag, stream backpressure | [`stream-lag.md`](stream-lag.md) | KafkaConsumerLagGrowing, StreamBackpressureSustained |
| Stale market data | [`market-data-stale.md`](market-data-stale.md) | MarketDataStale |
| Dead-letter (DLQ) spike | [`stream-dlq.md`](stream-dlq.md) | DLQRateHigh |
| Market-data replay and backfill (procedure) | [`market-data-replay.md`](market-data-replay.md) | — |
| Postgres or TimescaleDB down, slow or out of connections | [`database.md`](database.md) | DatabaseDown, DBLatencyHigh, DBPoolExhausted |
| AI service down | [`ai-service-down.md`](ai-service-down.md) | AIServiceDown |
| Approval backlog, AI investigation failure | [`ai-approvals.md`](ai-approvals.md) | ApprovalsPendingTooLong |
| Certificate and key rotation (procedure) | [`cert-key-rotation.md`](cert-key-rotation.md) | — |

Master spec §13 names some runbooks differently: *kafka-consumer-lag* is `stream-lag.md`,
*database-latency* is `database.md`, *replay-market-data* is `market-data-replay.md` and
*ai-investigation-failure* is part of `ai-approvals.md`. Backup and restore, upgrades and
migrations are in [`operations.md`](../operations.md).
