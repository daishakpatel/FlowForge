# Stream aggregation (task 05.05)

The aggregator turns stored ticks into 1m and 5m window aggregates in `market_aggregates`: OHLCV,
VWAP, event count, moving average, volatility and an anomaly flag. Formulas and worked examples are
in [market-data-math.md](market-data-math.md); ingest is in [stream-processor.md](stream-processor.md).

Code: `internal/stream/aggregator`. It runs inside `cmd/flowforge-processor`, beside the ingest
pipeline, and is the pipeline's `WindowSink`.

**Windows are recomputed from the stored ticks, never updated incrementally** (ADR-011). A running
OHLC breaks under duplicates, out-of-order ticks and replays; a recompute is a pure function of the
stored set, so every path to the same set gives the same row.

```mermaid
flowchart LR
  P[processor batch] -- 1. persist ticks --> T[(market_ticks)]
  P -- 2. MarkDirty --> D[(market_dirty_windows)]
  P -- 3. commit offsets --> K[(Kafka)]
  D --> C[aggregator cycle, every 5 s]
  F[(open rows the watermark passed)] --> C
  C -- range query --> T
  C -- guarded upsert --> A[(market_aggregates)]
  C -- final close changed: next 20 windows --> D
  C -- after the write --> M[(market.aggregates)]
```

## The dirty set

The processor marks the 1m and 5m windows of every stored tick dirty **before** it commits its
offsets. The set is a table, `market_dirty_windows` (migration `0006`), not memory, so a crash after
the commit cannot lose a recompute.

- **Deduplicated and coalescing:** one row per `(symbol, window_size, window_start)`. Marking a dirty
  window again only gives it a new `generation`, so many batches touching a hot window cost one
  recompute per cycle.
- **Cleared safely:** a cycle deletes only the marks whose generation it read. A window marked again
  while the cycle recomputed it stays dirty, so the newer ticks are picked up next cycle.
- **Bounded:** from `FF_STREAM_DIRTY_MAX` (100 000) dirty windows, `MarkDirty` returns
  `ErrBacklogFull`. The processor retries its batch uncommitted until a cycle drains the set: that is
  the backpressure. It wraps `processor.ErrBackpressure`, so the wait is not counted or logged as a
  batch failure. `Aggregator.Backlog` exposes the size for 05.06's fetch pause: the last count of
  the table plus the marks since (an over-estimate, the safe side). The first `MarkDirty` after a
  start counts the table, which survives restarts.

## A cycle

`Aggregator.Run` runs `Cycle` every `FF_STREAM_PROVISIONAL_INTERVAL` (5 s), or straight away again
while a cycle hits its limit of 1 000 windows per source. One cycle:

1. **Collects** the dirty windows (oldest marks first) and the open rows whose symbol's watermark
   has passed their end (they need finalizing even with no new ticks). An open row whose ticks
   retention removed is skipped: it cannot be recomputed and would otherwise come back every
   cycle.
2. **Recomputes** each, in `(symbol, size, start)` order so a window sees the earlier windows' new
   closes:
   - `SELECT` the window's ticks (`ix_ticks_symbol_time`), then `domain.Aggregate`. 5m windows come
     from the ticks directly, never from 1m rows, so errors cannot compound.
   - The status, from the symbol's latest stored tick (below).
   - The indicators, from the preceding final windows (below).
3. **Upserts** the row only if a computed column differs, then `version + 1` and `last_updated_at`.
   Recomputing an unchanged window writes nothing: the row's `xmin` stays the same
   (`TestPGStore_GoldenFinalAndNoRedundantWrite`).
   Before the upsert, it **cascades:** when the window becomes final, or its final close changes, the
   next 20 stored windows of its symbol and size are marked dirty (below). Marking first means a
   failure after the write cannot lose the cascade: the window is still dirty, and its next attempt
   sees the same change.
4. **Clears** the marks it handled, then **publishes** the written rows.

**Failures:**
- **One window that fails** (for example over `MaxWindowTicks`) is logged and counted
  (`flowforge_stream_aggregates_total{result="error"}`), keeps its mark, and is retried next cycle.
  The other windows go on: one bad window never stops aggregation, or ingest through the backlog.
- **A failed store call outside a window** (listing, clearing, counting) fails the cycle: it is
  logged, counted and retried next interval, and the uncleared marks stay dirty.

## Open and final rows

A window's watermark is its **symbol's** latest stored event time minus `FF_STREAM_ALLOWED_LATENESS`
(30 s). A window is `open` until that watermark reaches its end, then `final`:

- **Open rows** are provisional: recomputed every cycle while ticks arrive, so readers see fresh
  numbers.
- **Final** means no on-time data is expected. A late tick within `FF_STREAM_MAX_LATENESS` (10 min)
  still lands: the processor stores it with `late = true` and marks the window dirty, so the final
  row is recomputed, its version increments, and it stays final. A later tick is rejected by the
  processor (`too_late`, DLQ) and never reaches the aggregate.

Why the symbol's watermark rather than the processor's per-partition one: it depends only on the
stored ticks, so a replay into a fresh database finalizes the same windows. The cost is that a symbol
that stops trading keeps its last window or two `open` until it trades again.

## Indicators and the cascade

Each window's indicators read the closes of the **preceding final windows** of the same symbol and
size (minutes without ticks are skipped, not filled):

- **Moving average:** the last 5 closes, this window's included.
- **Volatility:** the last 20 closes, this window's included.
- **Anomaly:** this close against the previous 20 (z-score, k = 3, at least 10 samples).

A window's indicators therefore change when an earlier window becomes final or its final close
changes. Then the next `CascadeDepth` = 20 stored windows (the longest history any indicator reads, or
the configured one if longer) are marked dirty. Their own closes do not change, so they cascade no further: one change costs at most
20 extra recomputes per window size (`TestCycle_CascadeIsBounded`). Open windows are not in anyone's
history, so their changes never cascade.

## Convergence

**Claim:** for the same set of unique ticks, whatever the order, duplication or replay, and however the
cycles interleave with ingest, the settled `market_aggregates` rows are identical (`version` and
`last_updated_at` aside).

**Why:**

1. **Ticks:** `market_ticks` stores each `(event_id, event_time)` once, so every path ends with the
   same stored set.
2. **OHLCV, VWAP and status** are pure functions of a window's stored ticks and its symbol's latest
   stored tick. Every window that gains a tick is marked dirty and recomputed after it is stored.
   Every open window whose symbol's watermark later passes it is found by the finalize query. So each
   window's last recompute sees the final set.
3. **Indicators** read only final rows of earlier windows. By induction over window start, earlier
   final rows converge; any change to one (becoming final, or a new close) re-marks the windows that
   read it.

**Tests:**
- `TestConvergence_OrderDuplicationReplay`: 50 seeded runs on the in-memory store, each shuffling the
  same 400 ticks with 80 duplicates and a replay of the first 100, in random batches with cycles in
  between.
- `TestConvergence_RealDatabase`: 3 seeds through the real queries, each into a fresh database.
- **Caveat:** volatility and z-scores are `float64`, so they are bit-identical on one platform, not
  necessarily across platforms ([market-data-math.md](market-data-math.md)).

## Publishing (`market.aggregates`)

Every written row is published after its upsert commits: `market_aggregate.v1`, key = symbol, event
id `<symbol>/<size>/<window_start>/v<version>` (one per write, so consumers can dedupe). Prices are
JSON numbers written from their exact decimal text.

**Publishing is best effort.** A failure is logged and counted (`flowforge_stream_aggregate_events_total{result="error"}`),
not retried, and a crash between the upsert and the publish loses the event. A shutdown does not:
the rows a cycle wrote before it stopped are still published, with a 10 s bound. The topic is
derived data: `market_aggregates` is the record, and every event can be rebuilt from it.

**Known gaps** (00E contract questions, for the human):
- `market_aggregate.v1` has no `status` field, so a consumer cannot tell an open event from a final
  one without reading the table.
- 00E §7 keys `market.aggregates` by symbol on a `compact,delete` topic, so compaction keeps only
  the latest window per symbol. The topic is rebuildable within its 7-day retention only.

## Operations

| Key | Default | Meaning |
|---|---|---|
| `FF_STREAM_PROVISIONAL_INTERVAL` | `5s` | How often dirty windows are recomputed |
| `FF_STREAM_DIRTY_MAX` | `100000` | Dirty windows at which the processor's batches wait |
| `FF_STREAM_ALLOWED_LATENESS` | `30s` | Shared with the processor: how far a window's watermark trails |

**Metrics** (00E §11.1):
- `flowforge_stream_windows_marked_total`;
- `flowforge_stream_aggregates_total{result}` (open, final, unchanged, error);
- `flowforge_stream_aggregate_events_total{result}` (ok, error);
- `flowforge_stream_aggregator_cycles_total{result}`;
- `flowforge_stream_cascade_windows_total`;
- `flowforge_stream_dirty_windows`;
- `flowforge_stream_recompute_seconds`.

**Limits:**
- **One window holds at most 200 000 ticks** (`MaxWindowTicks`). A bigger window fails, and is
  retried every cycle, rather than aggregate a truncated set; the other windows are unaffected.
- **Several processors on one database** may recompute the same window in the same cycle. That is
  safe, because each recompute is a pure function and the guarded upsert skips identical values; it
  only repeats work.
- **Retention:** `market_ticks` keeps 14 days (`0004`), so a window older than that can no longer be
  recomputed. Its row stays as it was.
- **Numeric scale:** prices are written in their shortest form (`100.00` is stored as `100`). Values
  are exact, and comparisons are by value.
