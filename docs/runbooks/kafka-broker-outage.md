# Runbook: Kafka broker outage

The event bus is down or unreachable. FlowForge keeps running workflows without it: state lives in
Postgres, events wait in the transactional outbox (ADR-009), and the market-data pipeline pauses
and resumes without loss (ADR-011). This was verified by `TestKafkaOutageDoesNotAffectWorkflows`,
the chaos scenario CB3 and streaming fault scenario 2 ([`fault-report.md`](../testing/fault-report.md),
row *Kafka down*). Consumer lag on a healthy broker is [`stream-lag.md`](stream-lag.md) instead.

## Symptoms

- The outbox grows: `flowforge_outbox_backlog` and `flowforge_outbox_oldest_age_seconds` rise and
  `flowforge_outbox_publish_failures_total` increases on the leading scheduler.
- The processor's `/stats` shows no progress, and `flowforge_stream_freshness_seconds` climbs
  until `MarketDataStale` fires.
- Market-data producer tasks (`GENERATE_MARKET_DATA`) fail with a retryable error and retry.
- `docker compose ps kafka` shows the broker exited or unhealthy.

## Impact

- **Workflows are unaffected:** runs are scheduled, executed and finished as usual. Only the event
  stream is late.
- **Events are delayed, not lost:** every outbox row is published once the broker is back (chaos
  invariant I4). Consumers see them late, at least once, in order per run.
- **Market data stops** for the outage: no new ticks are stored and windows are not finalized.
  Nothing is lost on the processor side (it commits offsets only after writing); ticks the
  producer could not send are sent again on retry.

## Diagnosis

```bash
docker compose --profile streaming ps kafka kafka-topics processor
docker compose --profile streaming logs --tail=100 kafka
FF_KAFKA_BROKERS=localhost:19092 go run ./cmd/flowforgectl topics ensure -f deploy/kafka/topics.yaml   # reaches the broker? (idempotent)
docker compose --profile full exec postgres psql -U flowforge -c \
  "SELECT count(*), min(created_at) FROM outbox WHERE published_at IS NULL;"
```

- **The container exited:** its log says why; a full disk (`kafkadata` volume) is the usual cause.
- **It runs but clients can't reach it:** check the advertised listeners (`KAFKA_ADVERTISED_LISTENERS`
  in `docker-compose.yml`) and the network between the services and the broker.
- **It runs and is reachable but the outbox still grows:** the cause is the relay, not the broker.
  See [`outbox-backlog.md`](outbox-backlog.md).

## Mitigation

1. **Bring the broker back:**
   ```bash
   docker compose --profile streaming up -d kafka
   ```
   The volume keeps its data (fixed `CLUSTER_ID`), so topics and committed offsets survive.
2. **If the topics are missing** (a new volume): `make topics`.
3. **Nothing else is needed:** the relay drains the outbox, the processor resumes from its
   committed offsets, and failed producer tasks retry per their retry policy.
4. **Market-data windows that closed during the outage** converge as the late ticks arrive, up to
   `FF_STREAM_MAX_LATENESS`; ticks later than that are dead-lettered. Rebuild those windows with a
   replay ([`market-data-replay.md`](market-data-replay.md)).

## Verification

- `flowforge_outbox_backlog` falls back to its usual level and the outbox alerts resolve.
- The processor's `/stats` shows ticks stored again and `flowforge_stream_freshness_seconds` is
  back under a minute; `MarketDataStale` resolves.
- `SELECT count(*) FROM outbox WHERE published_at IS NULL` is near 0.

## Escalation

Escalate to the platform owner when the broker cannot be restarted or its volume is damaged (a
new volume loses unconsumed events still on the broker; the outbox keeps only those not yet
published). Escalate to the event-publishing owner when the broker is healthy and reachable but
the outbox does not drain.

## Related alerts

None. No alert names this runbook: a broker outage shows up as `OutboxBacklogGrowing`,
`OutboxOldestAgeHigh` ([`outbox-backlog.md`](outbox-backlog.md)) and `MarketDataStale`
([`market-data-stale.md`](market-data-stale.md)), whose runbooks send you here.
