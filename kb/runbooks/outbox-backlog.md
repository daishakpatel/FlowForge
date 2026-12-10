---
doc_id: incident-outbox-backlog
title: "Incident: outbox backlog"
type: runbook
tags: [incident, outbox, kafka, events]
version: 1
---
# Incident: outbox backlog

Workflow events are written to the `outbox` table in the same transaction as the state change, and the scheduler's relay publishes them to Kafka at least once.

## Symptoms

- `flowforge_outbox_backlog` (unpublished rows) and `flowforge_outbox_oldest_age_seconds` keep rising.
- `flowforge_outbox_publish_failures_total` rises.
- Consumers of `flowforge.workflow-events` and `flowforge.task-events` see no new events, while runs keep progressing.

## Likely causes

- Kafka is unreachable or has no leader for the topic: a transient failure. The relay retries with backoff (up to 30 s) for as long as it lasts and never dead-letters these rows.
- One run's row fails permanently (invalid envelope, too large): that run is held at the row until its `FF_OUTBOX_MAX_ATTEMPTS`-th (10) permanent failure, then the row is dead-lettered to `flowforge.dlq`. Other runs are not held back.
- No scheduler leader: the relay runs on the leader.
- The publisher is off: `FF_EVENT_PUBLISHER` is `log` or `none` rather than `kafka`.

## Diagnosis

- A backlog growing for every run means Kafka or the relay; one run stuck means a permanent failure on its row.
- Workflow execution does not depend on publishing: runs are unaffected by a Kafka outage.

## Mitigation

- Restore Kafka; the backlog drains on its own, in order per run.
- Inspect dead letters on `flowforge.dlq` and the outbox rows with `dead_at` set.
- See also: DLQ spike, scheduler failover, Kafka lag.
