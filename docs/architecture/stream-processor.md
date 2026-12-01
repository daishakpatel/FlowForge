# Stream processor: ingest (task 05.04)

`cmd/flowforge-processor` is the long-running market-data processor (ADR-012, amended by 05.04). It
consumes `market.ticks` as consumer group `FF_STREAM_GROUP` (default `flowforge-processor`) and does
four things with each record:
- sends what it cannot use to `market.invalid` with a reason;
- stores valid ticks in TimescaleDB `market_ticks`, deduplicated;
- tells the aggregation stage (05.05) which windows changed;
- commits the offsets.

Code: `internal/stream/processor` (pipeline, decode, DLQ, persistence, watermarks, metrics). Pure
rules: `internal/stream/domain` ([market-data-math.md](market-data-math.md)).

```mermaid
flowchart LR
  K[(market.ticks)] --> D[decode + validate + classify]
  D -- invalid / too late --> DLQ[(market.invalid)]
  D -- valid --> P[(Timescale: market_ticks + market_ingest_state, one tx)]
  DLQ --> P
  P --> S[WindowSink.MarkDirty → 05.05]
  S --> C[commit offsets]
```

## One batch

Since 05.06, `Pipeline.Run` runs bounded stages (fetch → decode → persist → ack tracker → commit),
several batches in flight; the stages, backpressure, rebalances and shutdown are in
[stream-backpressure.md](stream-backpressure.md). A batch is one partition's records from one
poll, and goes through these steps:

1. **Poll.** One `Consumer.Poll` returns at most `FF_STREAM_BATCH_SIZE` records (500) and waits at
   most `FF_STREAM_BATCH_MAX_WAIT` (200 ms). It returns as soon as records are buffered, so a batch
   can be smaller than the limit. The fetch splits them by partition; each partition always goes
   to the same decode and persist worker, so its batches stay in offset order.
2. **Plan.** This step runs once per batch, so every retry repeats the same decisions. The
   partitions' state (`market_ingest_state`: stored offset, latest event time) is read first. It is
   one small query, and it means a partition just taken over from another group member is judged
   by what that member stored. Each record is decoded (below) and classified by lateness. Rejects become DLQ records. Valid ticks become
   rows, along with each partition's ingest state (highest offset, latest stored event time) and
   the set of dirty windows (1m and 5m per tick).
3. **DLQ.** All rejects are published and acknowledged (`acks=all`, idempotent producer).
4. **Persist.** One short transaction holds both writes:
   - `INSERT … SELECT unnest(…) ON CONFLICT (event_id, event_time) DO NOTHING` for the rows;
   - an upsert of `market_ingest_state` per partition.

   It returns the number of new rows. The rest are counted as `flowforge_stream_duplicates_total`.
   The transaction never wraps a Kafka call.
5. **Mark dirty.** `WindowSink.MarkDirty` gets the windows that changed. It must be idempotent. In
   `flowforge-processor` the sink is the aggregator, which writes the durable dirty set
   ([stream-aggregation.md](stream-aggregation.md)); while that set is full it fails, and the batch
   waits uncommitted.
6. **Acknowledge** the batch to the ack tracker, which commits each partition's offsets up to its
   oldest unfinished batch, at most once per `FF_STREAM_COMMIT_INTERVAL` (1 s), and synchronously on
   a revoke and on shutdown.

Each of steps 3–5, and the state read, is **retried until it succeeds**, with a 100 ms backoff that
doubles to a 10 s cap (`flowforge_stream_batch_failures_total{stage}`). A poll that fails without
records backs off the same way (`stage="poll"`).

Metrics are counted only after the batch is stored. DLQ counts are also delayed, so a batch redone
after a crash before that point is counted once. A step is never skipped. When the context ends
mid-batch, `Run` drains for up to `FF_SHUTDOWN_TIMEOUT` and commits what became durable.

### Commit rule

**An offset is committed only after its record's effects are durable:** its DLQ record is
acknowledged, or its tick (or the duplicate it matched) is in the database. That makes processing
at-least-once. A crash anywhere before the commit redelivers the batch to the next owner, which then:
- inserts nothing new, because dedupe skips the stored rows;
- re-publishes the same DLQ records with the same ids;
- marks the same windows dirty again.

A failed commit is logged and counted (`flowforge_stream_commits_total{result="error"}`); the next
commit carries the same offsets or newer. `TestRun_KillNineTwentyTimesThenRestart` covers this end
to end: it SIGKILLs the processor 20 times mid-run, restarts it, and checks that rows equal the
unique events with no sequence gaps.

`market_ingest_state` is informational: offsets come from Kafka's group commits, not from this table.
Its upsert never moves `last_offset` or `max_event_time` backwards, because it uses `GREATEST`.

## Decode and validate (`Decode`)

Cheapest checks first. Each failure has a reason:

| Reason | When |
|---|---|
| `too_large` | The value is over 1 MiB (`MaxValueBytes`, the broker default) |
| `bad_json` | The value is not one JSON document |
| `unknown_event_type` | `event_type` is not `market.tick` |
| `unknown_version` | A `market.tick` whose `event_version` is not 1 |
| `schema_invalid` | It fails `envelope.v1` with the `market_tick.v1` payload. The detail is the schema violations, for example `/payload/price: …` for a price ≤ 0. Also used for a NUL (`\u0000`) in a text field, which Postgres cannot store |
| `missing_field`, `bad_symbol`, `nonpositive_price`, `negative_volume`, `future_timestamp`, `too_old` | It fails the domain rules (`domain.Validate`, evaluated at the batch's clock time) |
| `too_late` | It fails the lateness policy below |

Type and version are checked before the schema. A tick from a newer producer is reported as
`unknown_version`, not as a schema failure.

**Normalization:**
- the symbol is trimmed and upper-cased;
- `event_time` is converted to UTC;
- price and size become exact decimals (`numeric` in the database).

Prices and sizes are parsed from the JSON number's text and never pass through a float.

## Lateness at ingest

Each partition has a watermark: the latest event time stored on it, minus
`FF_STREAM_ALLOWED_LATENESS` (30 s). A tick is classified by the end of its one-minute window
(`domain.Classify`):

| Window | Classification | Result |
|---|---|---|
| Ends after the watermark | on time | Stored normally |
| Closed, at most `FF_STREAM_MAX_LATENESS` (10 m) ago | late | Stored with `late = true`, and the window is marked dirty for recomputation (`flowforge_stream_late_events_total{disposition="recompute"}`) |
| Closed longer ago | too late | Not stored. It goes to the DLQ as `too_late` (`{disposition="dlq"}`) |

The details:
- A partition's first tick sets its watermark.
- Ticks in a batch see the watermark that the ticks before them in the same batch moved.
- The watermarks come from `market_ingest_state`, read before every batch. Nothing is cached
  between batches.
- A retried batch classifies against the watermark it started with, so retries decide the same way.
- **Redelivery after a lost commit:** suppose a batch was stored, a crash came before its commit,
  and the batch is now redelivered. It is judged against a watermark its own ticks advanced. A
  tick at an offset at or below the partition's stored `last_offset` is therefore never rejected as
  `too_late`. Its earlier attempt already stored it or published its DLQ record (the DLQ write
  comes before the database write). It is skipped, and its windows are marked dirty again.

## DLQ contract (`market.invalid`, `market_invalid.v1`)

Every rejected record becomes one `market.invalid` record:
- **Envelope:** `event_type` is `market.invalid`, `producer` is `flowforge-processor`.
- **Event id:** `<source topic>/<partition>/<offset>` (clipped to 128 characters). It is stable,
  so a redelivered batch produces the same ids and DLQ consumers can dedupe. The record key and
  the `event_id` header carry the same id.
- **`reason` header:** the reason.

The payload fields:

| Field | Value |
|---|---|
| `reason` | One of the reasons above |
| `detail` | Optional, at most 1 024 characters, valid UTF-8 (a schema violation, or the late tick's event time) |
| `original` | The record value, base64 (it may not be valid JSON). Values over 256 KiB are truncated to their first 256 KiB, and `detail` says so, so the record stays under Kafka's 1 MiB limit |
| `source_topic`, `source_partition`, `source_offset` | Where the processor read it |

The reason strings are a contract: new reasons can be added, but existing ones are never renamed.

Poison never blocks: a reject is published and committed with its batch like any other record. A
DLQ publish that fails (Kafka unavailable) fails the batch. The batch is retried and not committed
meanwhile (`TestPipeline_DLQFailureRetriesTheBatchWithoutCommitting`). Rejects are never dropped
silently.

## Batch insert: unnest or COPY

The task offered two ways to insert a batch with `ON CONFLICT DO NOTHING`. `BenchmarkPersist`
(500-tick batches of new rows, local Docker TimescaleDB 2.31, Apple M-series, `-benchtime 3s`)
compared them:

| Method | Time per batch |
|---|---|
| One `INSERT … SELECT unnest($1::timestamptz[], …) ON CONFLICT DO NOTHING` (shipped, via sqlc) | **10.9 ms** |
| pgx `CopyFrom` into a temp table, then `INSERT … SELECT … ON CONFLICT DO NOTHING` | 13.3 ms |

`unnest` wins at this batch size. It is also one statement with no temp-table DDL, and it lives in
sqlc (`internal/persistence/mdqueries/ticks.sql`, generated into `internal/persistence/mdsqlc`).
sqlc cannot type a multi-argument `unnest(a, b, …)`, so the query uses one `unnest` per column in
the select list, which Postgres zips row by row. COPY may overtake it for batches far above 500;
since 05.06 a batch is one partition's share of a poll, so batches are smaller than 500, not larger.

## Configuration and operations

| Key | Default | Meaning |
|---|---|---|
| `FF_STREAM_GROUP` | `flowforge-processor` | The live consumer group |
| `FF_STREAM_BATCH_SIZE` | `500` | Records per batch |
| `FF_STREAM_BATCH_MAX_WAIT` | `200ms` | The longest wait for a batch |
| `FF_STREAM_ALLOWED_LATENESS` | `30s` | How far the watermark trails the latest event time |
| `FF_STREAM_MAX_LATENESS` | `10m` | How long a closed window still takes late ticks |
| `FF_STREAM_KEEP_RAW` | `false` | `true` stores each record value in `market_ticks.raw` (migration `0005`), for debugging only. The value is re-encoded first: lone UTF-16 surrogates become U+FFFD and numbers keep their exact text. A value containing `\u0000` is stored without `raw` |
| `FF_PROCESSOR_HTTP_ADDR` | `:8085` | `/metrics`, `/healthz`, and `/readyz` (which pings TimescaleDB) |
| `FF_MD_PG_DSN`, `FF_KAFKA_*` | | The database and the broker |

The full list is in [configuration.md](../configuration.md).

At start, the processor refuses to run on a marketdata schema older than its migrations
(`flowforge-migrate --db marketdata up`). SIGINT/SIGTERM stops it: the batch in flight is abandoned
uncommitted, and the processor leaves the group.

**Metrics** (00E §11.1):
- `flowforge_stream_ticks_inserted_total`
- `flowforge_stream_duplicates_total`
- `flowforge_stream_dlq_events_total{reason}`
- `flowforge_stream_late_events_total{disposition}`
- `flowforge_stream_batch_failures_total{stage}`
- `flowforge_stream_db_write_seconds`
- the stages' metrics (05.06): see [stream-backpressure.md](stream-backpressure.md).
