# Runbook: market-data replay and backfill

A replay re-reads a bounded range of `market.ticks` through the stream processor's own stages (decode → persist → aggregate) to rebuild `market_aggregates`, for example after a bug fix, a database restore or a gap a quality check found (task 05.07, FR-KAFKA-13). It is safe while the live processor runs. The code is `internal/stream/replay`; the CLI is `flowforgectl replay`; the REPLAY_RANGE task (05.10) and the approved AI action `replay_range` (06.06) call the same `replay.Service`.

## How a replay works

- **A job** is a row of `market_replay_jobs` (00E §12). Its id is the idempotency key: submitting an id again returns the existing job (a different spec under the same id is refused, `ErrIDConflict`), and running a finished job returns it unchanged.
- **Modes** (`replay.Spec`):

  | Mode | Reads from | Filter |
  |---|---|---|
  | `offset` | `--from-offset` on each partition | symbols, if given |
  | `timestamp` | the first record produced at or after `--from` (the record timestamp) | symbols, if given |
  | `time_range` | the first record produced at or after `--from` − 5 s (an event time is at most 5 s ahead of its record) | event time in [`--from`, `--to`), and symbols |

  `--partitions` limits any mode to some partitions. `--dry-run` resolves the range, records how many records it holds (`events_read`), and writes nothing.
- **Bounded:** the end of every partition is its end offset **captured when the job starts**, so the job ends even while the topic grows. A partition is paused once its last record in range is read.
- **Isolated from live consumption:** the replay reads its partitions by direct assignment (`kafka.NewPartitionReader`). It joins no consumer group and commits no Kafka offsets, so the live group (`FF_STREAM_GROUP`) is never moved. The name `flowforge-replay-<id>` keys only the replay's own `market_ingest_state` rows, so its lateness watermarks start fresh and never mix with the live ones.
- **The same stages, with a replay flag** (`processor.Config.Replay`): the time-relative checks (`future_timestamp`, `too_old`) are judged at each record's timestamp, when it was produced: the live decision as long as the live processor kept up (a tick live consumed past `too_old` may be stored by a replay). Invalid records in range, which the live run sent to `market.invalid`, are **counted, not sent again** (`progress.dlq_suppressed`; a record that cannot be decoded counts even when a symbol or time filter is set, since it has no symbol). Filtered-out ticks are not stored but still advance the lateness watermark, as they did live.
- **Progress** is the pipeline's durable prefix per partition (its ack tracker), saved to the job row (`progress.partitions[p].next`) where the live pipeline would commit Kafka offsets. `events_read` counts records in range handed to the pipeline, `events_written` the ticks stored or found already stored, `progress.inserted` the new ones.
- **Recompute:** every stored tick marks its windows dirty (05.05). A replay runs its own aggregator while it reads, then recomputes until a cycle writes nothing (within `FF_SHUTDOWN_TIMEOUT`); whatever it does not reach stays in the durable dirty set for the live aggregator.
- **Rate:** at most `FF_REPLAY_MAX_EVENTS_PER_SEC` (5000) records a second, so replay writes leave room for live ones. The rest of the stream settings (`FF_STREAM_*`, `FF_MD_PG_DSN`, `FF_KAFKA_BROKERS`) are the processor's ([configuration](../configuration.md)).
- **Retention guard:** a range that starts before what the topic retains fails at once with `ErrExpired` and the message "load it from a file source instead": an offset below the partition's log start; a start time older than the topic's `retention.ms` (7 days for `market.ticks`); or a start time whose first record is the partition's oldest one left when records were deleted before it (`retention.bytes`, `DeleteRecords`), since records between may be gone.
- **Clean-up:** when a job ends, its `market_ingest_state` rows (its own group) are deleted.

### Why overlapping with live traffic is safe

Ticks are deduplicated on `(event_id, event_time)` (`ON CONFLICT DO NOTHING`), and every window is recomputed from the stored ticks, never updated incrementally (ADR-011). A tick stored by both the live run and a replay is stored once; a window recomputed by both converges to the same row. Tested: `TestReplay_ConcurrentWithLiveMatchesLiveAlone`.

### Determinism

Replaying a fixed offset range into a fresh database gives byte-identical `market_aggregates` (excluding `version` and `last_updated_at`) to the live run over the same records: `TestReplay_DeterministicIntoAFreshDatabase` compares a SHA-256 of the canonical dump. This holds when the replay starts where the live run started (offset 0, or the live group's first offset): a replay starting mid-stream has fresh watermarks, so a tick the live run rejected as `too_late` may be stored by it.

### Job lifecycle

```mermaid
stateDiagram-v2
  [*] --> pending: Submit
  pending --> running: Run (offsets resolved)
  pending --> failed: retention guard / bad partition
  pending --> cancelled: Cancel
  running --> succeeded: every partition durable to its end
  running --> failed: pipeline error
  running --> cancelled: Cancel, or the runner's context ended (error "interrupted: …")
```

## Symptoms

- A quality check or the dashboard shows wrong or missing aggregates for a known range, while `market_ticks` or the topic still has the data.
- `flowforgectl replay status <id>` shows a job `failed`, or `running` long after it should have ended.

## Impact

- **While a replay runs:** extra TimescaleDB writes (bounded by `FF_REPLAY_MAX_EVENTS_PER_SEC` and `FF_STREAM_PERSIST_WORKERS`) and extra recompute. Live data is never lost or regressed: duplicates are skipped and recomputes converge.
- **A failed or cancelled replay** leaves the data consistent: every stored tick's windows are marked dirty before its progress is saved, and the dirty set is durable, so the windows are recomputed by the replay's last cycle or by the live aggregator.

## Diagnosis

```bash
export FF_MD_PG_DSN=postgres://md:md@localhost:5433/marketdata?sslmode=disable   # Compose dev defaults
export FF_KAFKA_BROKERS=localhost:19092
bin/flowforgectl replay status rpl_01JD...             # status, events_read, events_written, error
bin/flowforgectl -o json replay status rpl_01JD...     # also progress: per-partition start/end/next
```

- **`failed` with "older than the topic's retention":** the range is gone from Kafka; see Mitigation 3.
- **`running` but `updated_at` is old:** its runner died (the process was killed). There is no lease; see Mitigation 4.
- **`succeeded` but aggregates still look wrong:** check `SELECT count(*) FROM market_dirty_windows` (the live aggregator's backlog) and the processor's `flowforge_stream_aggregator_*` metrics.

## Mitigation

1. **Replay a range** (it runs in the foreground until it ends; Ctrl-C cancels it):
   ```bash
   bin/flowforgectl replay start --mode time_range --from 2026-11-30T09:00:00Z --to 2026-11-30T10:00:00Z --symbols ACME,BRK.B
   bin/flowforgectl replay start --mode offset --from-offset 0 --partitions 2 --id fix-p2-2026-11-30
   bin/flowforgectl replay start --mode timestamp --from 2026-11-30T09:00:00Z --dry-run   # how much would be read
   ```
   Give `--id` to make a retry safe; without it a new `rpl_…` id is generated.
2. **Cancel a replay** from another terminal: `bin/flowforgectl replay cancel <id>`. Its runner stops within about a second, drains what it has in flight and recomputes the touched windows.
3. **The range is past retention:** load it from a file with the producer's file source (`flowforge-producer --source file`, [generator](../architecture/market-data-generator.md)), then let the live processor ingest it.
4. **A job stuck in `running`** (its runner was killed): `replay cancel <id>`, then start a new job under a new id. Its ticks are already stored (dedupe makes the overlap harmless).

## Verification

- `replay status <id>` shows `succeeded`, with `events_read` equal to the records in range (compare a `--dry-run` of the same spec).
- `SELECT count(*) FROM market_dirty_windows` drains to 0 within a few `FF_STREAM_PROVISIONAL_INTERVAL`s.
- The live group's lag is unaffected: a replay never commits to `FF_STREAM_GROUP`.

## Escalation

If aggregates stay wrong after a successful replay over the whole affected range, the problem is in the aggregation, not in the data: escalate to the stream-processing owner with the job id, the spec and a sample window (`symbol`, `window_size`, `window_start`). The tests to start from are in `internal/stream/replay/replay_integration_test.go`.

## Limitations

- **No resume:** a job whose runner died stays `running` until cancelled; start a new id.
- **`time_range` reads to the captured end** of each partition, since a late tick may arrive long after its window: an old range reads everything after it.
- **No transactional producers:** completion assumes the last offset in range holds a record (FlowForge producers are idempotent, not transactional). A transaction marker there would keep a job `running` until cancelled.
- **Metrics:** the replay's pipeline and aggregator metrics are private to the job; its progress is the job row.
- **`flowforgectl replay` talks to the database and the brokers directly,** not the API; there is no REST route for replays (05.10 and 06.06 use the Go service).

## Related alerts

None. A replay is an operator procedure, not an alert response: it is the mitigation of [`market-data-stale.md`](market-data-stale.md) and [`stream-dlq.md`](stream-dlq.md) once the cause is fixed.
