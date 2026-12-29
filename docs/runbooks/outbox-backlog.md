# Runbook: event outbox backlog

Alerts: **OutboxBacklogGrowing** (ticket: over 100 unpublished events, growing over both the last 10 minutes and the last hour, for 10 minutes) and **OutboxOldestAgeHigh** (page: the oldest unpublished event is over 5 minutes old, for 5 minutes). The relay on the leading scheduler publishes the `outbox` table to Kafka ([`event-publishing.md`](../architecture/event-publishing.md)). Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- **FlowForge / Outbox and databases:** "Outbox backlog and oldest event" rising; "Publish failures and dead letters" non-zero.
- Kafka consumers (the processor's workflow-event topics, external subscribers) see events late or not at all.

## Impact

Workflow state is correct in Postgres (the API, UI and SSE read it directly); only event delivery to Kafka is late. Nothing is lost: events stay in the outbox until published, or go to `flowforge.dlq` after `FF_OUTBOX_MAX_ATTEMPTS` permanent failures.

## Diagnosis

```bash
docker compose --profile full logs --tail=100 scheduler-1 scheduler-2 scheduler-3 | grep -i -E 'relay|outbox|kafka'
docker compose --profile full exec postgres psql -U flowforge -c \
  "SELECT count(*), min(created_at) FROM outbox WHERE published_at IS NULL;"
```

- **No leader** ([`scheduler-failover.md`](scheduler-failover.md)): nobody runs the relay.
- **Kafka down or unreachable:** publish failures rise; the relay retries until it is back.
- **Permanent failures** (too large, unknown topic): rows are dead-lettered; see `outbox.dead_at`.
- **The scheduler runs with `FF_EVENT_PUBLISHER` other than `kafka`:** nothing is published by design (the Compose default); the backlog is then expected and only the retention job clears it.

## Mitigation

1. Restore Kafka or scheduler leadership; the relay drains the backlog on its own.
2. Dead-lettered events: replay them from `flowforge.dlq` once the cause is fixed.

## Verification

The backlog falls and the oldest age drops to seconds; the alerts resolve.

## Escalation

A backlog that does not drain with Kafka and a leader healthy: escalate with the relay's logs.

## Related alerts

- **OutboxBacklogGrowing** (ticket, after 10m): The event outbox backlog is over 100 and has grown over both 10 minutes and 1 hour
- **OutboxOldestAgeHigh** (page, after 5m): The oldest unpublished event is over 5 minutes old

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
