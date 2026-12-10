---
doc_id: incident-stale-market-data
title: "Incident: stale market data"
type: runbook
tags: [incident, marketdata, freshness, streaming]
version: 1
---
# Incident: stale market data

## Symptoms

- `GET /internal/v1/marketdata/freshness` shows `now − max(event_time)` far above normal, overall or for some symbols.
- `flowforge_stream_freshness_seconds{symbol="all"}` grows.
- The market-data quality check reports a critical `staleness` finding: a symbol's latest tick is older than 5 minutes while the market is open.

## Likely causes

- No input: the tick generator or upstream feed stopped, so `market.ticks` receives nothing.
- The processor is behind or down (see the Kafka lag note).
- Ticks are rejected: they go to `market.invalid` instead of being stored (see the DLQ spike note).
- The market is closed: a closed market expects no windows and is never stale.

## Diagnosis

- Lag near zero while freshness grows means no input; lag growing means the processor is behind.
- A symbol silent for over 24 hours drops out of freshness; the quality check still reports it.
- Compare `flowforge_stream_ticks_inserted_total` with `flowforge_stream_dlq_events_total{reason}`.

## Mitigation

- Restore the input or the processor; windows recompute as ticks arrive.
- Ticks arriving late are recomputed up to `FF_STREAM_MAX_LATENESS` (10 min) after their window closed; older ones go to the DLQ as `too_late`, and a replay rebuilds those windows.
- See also: Kafka lag, DLQ spike, replay procedure.
