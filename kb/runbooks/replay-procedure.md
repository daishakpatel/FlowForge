---
doc_id: incident-replay-procedure
title: "Procedure: replaying a market-data range"
type: runbook
tags: [incident, replay, marketdata, kafka]
version: 1
---
# Procedure: replaying a market-data range

A replay rebuilds aggregates from a bounded range of `market.ticks` while live processing continues. The full design and safety notes are in the market-data replay runbook (`docs/runbooks/market-data-replay.md`).

## When to replay

- Windows were stored wrong or are missing after an outage, a processor bug, or ticks dead-lettered as `too_late`.
- The quality check reports gaps or anomalies that the raw ticks do not explain.

## How

- From the command line: `flowforgectl replay start --mode offset|timestamp|time_range` with `--from`, `--to`, `--partitions` or `--symbols`, and `--dry-run` to preview. `replay status <id>` and `replay cancel <id>` follow it.
- From a workflow: the `REPLAY_RANGE` task.
- From an investigation: the AI may only propose `replay_range`; a human approves it, and FlowForge executes it after re-validating the parameters.

## Safety

- Replays are idempotent by replay id and do not touch the live consumer group's offsets.
- They are paced by `FF_REPLAY_MAX_EVENTS_PER_SEC` (5000) to protect the database.
- A range older than the topic's retention (7 days for `market.ticks`) fails fast rather than replaying part of it.
- See also: Stale market data, DLQ spike, Kafka lag.
