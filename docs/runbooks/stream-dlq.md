# Runbook: market-data dead letters

Alert: **DLQRateHigh** (ticket: over 1% of market-data events, and over 6 a minute, went to the dead-letter topic `market.invalid` for 10 minutes). The processor dead-letters what it cannot store: invalid ticks, and ticks later than `FF_STREAM_MAX_LATENESS` (`too_late`). Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- **FlowForge / Market data:** "Dead letters by reason" rising (`flowforge_stream_dlq_events_total{reason}`).

## Impact

Those ticks are missing from aggregates, so OHLCV for the affected windows is incomplete. They are kept in `market.invalid` (14 days) with their reason, so they can be inspected and replayed.

## Diagnosis

```bash
curl -fsS http://127.0.0.1:8085/metrics | grep flowforge_stream_dlq_events_total     # which reason
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic market.invalid --max-messages 5 --property print.headers=true
```

- **`too_late`:** the producer or a replay sends events older than the lateness bound; check its clock and replay ranges.
- **Invalid payloads:** a producer bug or schema change; the headers name the check that failed.

## Mitigation

1. Fix the producer (clock, schema, payload).
2. Replay the affected range once fixed ([`market-data-replay.md`](market-data-replay.md)).

## Verification

The dead-letter rate falls back toward zero and the alert resolves.

## Escalation

Escalate to the producer's owner with a sample of dead-lettered events and their reasons.
