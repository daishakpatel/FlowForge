---
doc_id: incident-dlq-spike
title: "Incident: dead-letter queue spike"
type: runbook
tags: [incident, dlq, kafka, streaming]
version: 1
---
# Incident: dead-letter queue spike

FlowForge has two dead-letter topics: `market.invalid` for ticks the processor rejects, and `flowforge.dlq` for outbox events the relay could not publish.

## Symptoms

- `flowforge_stream_dlq_events_total{reason}` jumps: ticks land on `market.invalid` with a reason header.
- Or `flowforge_outbox_dead_letters_total` rises: workflow events land on `flowforge.dlq`.

## Likely causes

- Tick reasons: `bad_json`, `unknown_event_type`, `unknown_version`, `schema_invalid`, `missing_field`, `bad_symbol`, `nonpositive_price`, `negative_volume`, `future_timestamp`, `too_old`, `too_large`, and `too_late` for ticks behind the lateness policy.
- A producer released a new payload shape or version, or its clock is wrong (`future_timestamp`, `too_old`).
- Outbox dead letters: an envelope is invalid or too large for Kafka, and failed permanently `FF_OUTBOX_MAX_ATTEMPTS` (10) times.

## Diagnosis

- Group the spike by `reason`: one dominant reason points to one producer change.
- `too_late` after an outage means the processor fell behind; see the Kafka lag note.
- For outbox dead letters, the outbox row keeps `dead_at`, `attempts`, `permanent_attempts` and `last_error`.

## Mitigation

- Fix the producer; dead letters are kept 14 days for inspection.
- Rebuild affected windows with a replay once the cause is fixed (needs approval).
- Dedupe consumers of `flowforge.dlq` on `event_id`: a crash can send a dead letter twice.
- See also: Outbox backlog, stale market data, replay procedure.
