# Runbook: stream processor lag and backpressure

Alerts: **KafkaConsumerLagGrowing** (ticket: the processor's consumer lag summed over partitions is over 10000 and has grown over both 15 minutes and 1 hour, for 10 minutes) and **StreamBackpressureSustained** (ticket: the processor has paused fetching for 5 minutes straight). Pipeline: [`stream-processor.md`](../architecture/stream-processor.md). Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- **FlowForge / Market data:** "Consumer lag by partition" rising; "Backpressure" at 1; ingest rate flat while the producer's rate is higher.
- Freshness grows ([`market-data-stale.md`](market-data-stale.md) if it passes 2 minutes).

## Impact

Aggregates and the dashboard's charts lag behind real time. No data is lost: Kafka keeps the records (retention in `00E`), and the processor resumes from its committed offsets.

## Diagnosis

```bash
# a processor run on the host: its pipeline view and metrics (FF_PROCESSOR_HTTP_ADDR, :8085 by default)
curl -fsS http://127.0.0.1:8085/stats
curl -fsS http://127.0.0.1:8085/metrics | grep -E 'flowforge_stream_(lag|backpressure|batch_failures)'
# in Compose the port is not published: read the same metrics in Prometheus (job processor), and the log
docker compose --profile full logs --tail=100 processor
```

- **Backpressure on, dirty windows near `FF_STREAM_DIRTY_MAX`:** the aggregator cannot keep up; TimescaleDB is slow (see [`database.md`](database.md) and TimescaleDB's CPU and disk).
- **Batch failures rising:** writes to TimescaleDB fail; the processor retries them.
- **Lag rising, no backpressure:** fetch or decode is the bottleneck, or the producer's rate exceeds capacity (5000 events/s per instance is the target).

## Mitigation

1. Fix TimescaleDB if it is the bottleneck.
2. Raise `FF_STREAM_PERSIST_WORKERS` (more concurrent writes) when TimescaleDB has headroom.
3. Lower the producer's rate for a demo, or add partitions and processor instances.

## Verification

Lag falls back toward zero, backpressure turns off, and the alerts resolve.

## Escalation

Lag that keeps growing at a normal input rate: escalate with `/stats` output and the processor's logs.

## Related alerts

- **KafkaConsumerLagGrowing** (ticket, after 10m): Processor consumer lag is over 10000 and has grown over both 15 minutes and 1 hour
- **StreamBackpressureSustained** (ticket, after 5m): The stream processor has been under backpressure for 5 minutes

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
