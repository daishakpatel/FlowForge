# Runbook: market data stale

Alert: **MarketDataStale** (page: the newest market-data tick is over 2 minutes old, for 2 minutes, i.e. no new event for about 4 minutes). It reads `flowforge_stream_freshness_seconds{symbol="all"}`: now minus the latest tick's event time, refreshed by the processor every 15 s; it also fires when the processor answers but has no such series (it drops it when it cannot read TimescaleDB). Pipeline: [`stream-processor.md`](../architecture/stream-processor.md). Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- **FlowForge / Market data:** freshness climbing; ingest rate at zero.
- The `market-data-hourly` workflow's quality check fails on freshness.

## Impact

Dashboards and aggregates stop moving; downstream workflows act on old data or fail their quality checks.

## Diagnosis

Follow the data from the producer to the processor:

```bash
# is anything sending? (the producer, or a workflow's GENERATE_TICKS on a worker)
curl -fsS http://127.0.0.1:9090/api/v1/query \
  --data-urlencode 'query=sum by (job, result) (rate(flowforge_producer_events_total[5m]))'
# is the processor consuming? its lag per partition
curl -fsS http://127.0.0.1:9090/api/v1/query --data-urlencode 'query=flowforge_stream_lag'
# a producer or processor run on the host serves the same on its ops port (:8084, :8085 /stats)
docker compose --profile full logs --tail=100 kafka processor
```

- **The producer sends nothing:** it is down or stopped (ServiceDown fires for it).
- **Producer sends, lag grows:** the processor is behind ([`stream-lag.md`](stream-lag.md)).
- **Lag zero, freshness grows:** the producer sends old event times (a replay), or nothing reaches the topic (Kafka).

## Mitigation

1. Restore the producer, Kafka or the processor, whichever stopped.
2. Gaps the outage left: replay them ([`market-data-replay.md`](market-data-replay.md)).

## Verification

Freshness returns to seconds and the alert resolves; the next quality check passes.

## Escalation

Escalate to the market-data owner when the producer's source is the cause.

## Related alerts

- **MarketDataStale** (page, after 2m): The newest market-data tick is over 2 minutes old

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
