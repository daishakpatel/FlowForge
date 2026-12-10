---
doc_id: incident-db-latency
title: "Incident: database latency"
type: runbook
tags: [incident, database, postgres, latency]
version: 1
---
# Incident: database latency

## Symptoms

- `GET /internal/v1/db/health` reports a high `latency_ms` for its read-only `SELECT 1`, or a connection pool near its limit.
- `flowforge_scheduler_tick_duration_seconds` grows: scheduling decisions slow down and queued tasks wait longer.
- On the market-data side, `flowforge_stream_db_write_seconds` grows and Kafka lag follows.
- API requests answer `503 UNAVAILABLE` with `Retry-After` when the database cannot be reached.

## Likely causes

- Lock contention, or a long transaction holding locks.
- Connection-pool exhaustion: more concurrent requests than connections.
- Disk or CPU saturation on the database host, or autovacuum falling behind.
- A missing index after a schema change: every list query has a LIMIT, so a sequential scan shows up as latency rather than as unbounded reads.

## Diagnosis

- Is it the `flowforge` database (scheduler, API) or the `marketdata` TimescaleDB (processor, analytics)? They are separate.
- Compare the pool statistics in `/internal/v1/db/health` with the request rate.
- A scheduler frozen mid-transaction is ended by `idle_in_transaction_session_timeout`.

## Mitigation

- Remove the source of contention (end the long transaction) or add capacity.
- Leadership and fencing need Postgres: while it is down no scheduler can activate an epoch, by design.
- See also: Kafka lag, scheduler failover, outbox backlog.
