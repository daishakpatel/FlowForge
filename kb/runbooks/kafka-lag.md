---
doc_id: incident-kafka-lag
title: "Incident: Kafka consumer lag is growing"
type: runbook
tags: [incident, kafka, lag, streaming]
version: 1
---
# Incident: Kafka consumer lag is growing

## Symptoms

- `flowforge_stream_lag{partition}` rises on one or more partitions of `market.ticks`.
- `GET /internal/v1/kafka/lag` (or `/internal/v1/marketdata/lag`) shows the `flowforge-processor` group (`FF_STREAM_GROUP`) falling behind.
- Market data turns stale: `flowforge_stream_freshness_seconds{symbol="all"}` grows.

## Likely causes

- The processor is down or restarting: its partitions wait for the group session timeout (`FF_STREAM_SESSION_TIMEOUT`, 45 s) before another member takes them.
- Backpressure: the aggregator has too many dirty windows (`FF_STREAM_DIRTY_MAX`) and ingest waits; `flowforge_stream_backpressure_active` is 1.
- Slow TimescaleDB writes: `flowforge_stream_db_write_seconds` rises and the persist workers (`FF_STREAM_PERSIST_WORKERS`) are saturated.
- A burst of input larger than the processor's throughput (batch size `FF_STREAM_BATCH_SIZE`, 500).

## Diagnosis

- Is lag on every partition (processor down or DB slow) or one partition (a hot symbol or a stuck consumer)?
- `GET /internal/v1/marketdata/pipeline` shows the processor's counters and DB write latency, and which parts are missing.
- `flowforge_stream_batch_failures_total{stage}` tells which stage fails: poll, dlq, db or sink.

## Mitigation

- Restart a dead processor; lag drains once it consumes again. Offsets are committed only after a batch is durable, so nothing is lost.
- If the database is slow, fix the database first (see the DB latency note); adding processors does not help a saturated database.
- After a long outage, check freshness and run the market-data quality check; rebuild bad windows with a replay (needs approval).
- See also: Stale market data, DB latency, replay procedure.
