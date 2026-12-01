# Stream backpressure, offsets and shutdown (task 05.06)

`flowforge-processor` runs its ingest ([stream-processor.md](stream-processor.md)) as bounded
stages, with several batches in flight. This doc covers the stages, their memory bound, how
backpressure pauses the fetch, the commit invariant, rebalances and the graceful shutdown
(FR-KAFKA-11, FR-KAFKA-12; master spec §6.2, "TimescaleDB slow/down").

Code: `internal/stream/processor` (`stages.go`, `acktracker.go`, `backpressure.go`,
`rebalance.go`, `shutdown.go`) and the stream consumer `kafka.NewStreamConsumer`.

## The stages

```mermaid
flowchart LR
  F[fetch: Poll, split by partition] -->|queue, depth 4| D[decode workers ×2]
  D -->|queue, depth 4| P[persist workers ×4: DLQ, DB tx, dirty set]
  P --> T[ack tracker]
  T -->|contiguous prefix| C[commit, ≤ 1/s]
  P -. queue ≥ 3/4 .-> PAUSE[pause fetch]
  AGG[aggregator dirty set ≥ cap] -. .-> PAUSE
```

- **Fetch** (one goroutine) polls at most `FF_STREAM_BATCH_SIZE` records, splits them by
  partition into **batches**, registers each with the ack tracker, and hands it to its
  partition's decode worker.
- **Decode** (`FF_STREAM_DECODE_WORKERS`, 2) decodes and validates each record.
- **Persist** (`FF_STREAM_PERSIST_WORKERS`, 4) makes a batch durable: DLQ records, then the ticks
  and ingest state in one transaction, then the dirty windows. Each step is retried until it
  succeeds. The persist workers are the **DB write limiter**: at most that many transactions run at
  once, and the pool is sized to them plus two connections (aggregator, `/readyz`).
- **Ordering:** a partition is pinned to one decode worker and one persist worker
  (`partition mod workers`), so its batches are handled in offset order, which the lateness policy
  needs. Different partitions run in parallel.
- Every queue is a bounded channel of `FF_STREAM_QUEUE_DEPTH` (4) batches. Nothing else buffers
  records: no unbounded slice or map holds them.

## The memory bound

Records in the processor at once:

`(decode workers + persist workers) × queue depth × batch size + the batches in the workers' hands`

and the client's fetch buffers on top: `FetchMaxBytes` 16 MiB a fetch response, 1 MiB a partition.
The aggregator's dirty set (05.05) is a table, so it costs no processor memory; its cap only pauses
the fetch.

With the defaults: `(2 + 4) × 4 × 500` = 12 000 queued records at most, a few MiB at the ~400 bytes a
tick takes, plus the fetch buffers, well under 64 MiB.

`TestStaged_SlowDatabaseKeepsMemoryBoundedAndLosesNothing` measures it: 60 000 ticks waiting in
Kafka, 2 s of latency on every database round trip, 2 + 2 workers. The heap grew **3 MiB** while
stalled (asserted below 64 MiB), the queues stayed within their 16 batches, and every tick was
stored once the latency went.

## Backpressure

Before each poll, and before any send that would block, the fetch checks two signals:

| Signal | Pause at | Resume at |
|---|---|---|
| The fullest stage queue | 3/4 of `FF_STREAM_QUEUE_DEPTH` | every queue at 1/4 or less |
| The aggregator's dirty set (`Aggregator.Backlog`) | `FF_STREAM_DIRTY_MAX` | below 90 % of it |

**Pausing** calls `PauseFetchTopics`: the client stops fetching, while the consumer keeps its
heartbeats and partitions.

**Thresholds:**
- **The fullest queue, not the total:** one slow worker saturates its partitions while the other
  queues stay empty.
- **Two thresholds (hysteresis):** keep a pause from flapping on every batch. Under steady
  saturation the fetch still pauses and resumes in a sawtooth (the queue drains to 1/4, refills to
  3/4). That is cheap: pause and resume are local calls, logged at debug level.

**Even without a pause, a full queue blocks the fetch,** so memory stays bounded either way.

**Metrics:** `flowforge_stream_backpressure_active` (1 while paused),
`flowforge_stream_backpressure_pauses_total` and `flowforge_stream_queued_batches`.

**A slow or failing database** holds the persist workers in their retries. Their queues fill, so
the fetch pauses and the consumer lag grows, with memory bounded. Once writes have failed for 10 s
without a success, `/readyz` reports the `pipeline` check failing. One success makes it ready again.

## The commit invariant

**An offset is committed only when it and every lower offset of its partition are durable** (in the
database, or acknowledged on the DLQ).

The **ack tracker** keeps each partition's in-flight batches in offset order, and offers to commit
only the end of the completed prefix. A batch that completes early waits for every earlier one.

**Commits** happen at most once per `FF_STREAM_COMMIT_INTERVAL` (1 s), counted from the start:
after a batch completes, or before a poll when idle. A failed commit is retried one interval later,
not after every batch. They also happen synchronously on a revoke and at shutdown. A commit never
moves an offset backwards.

**A batch that will not complete** (cut off by the shutdown deadline, or after a bug stopped the
pipeline) is *abandoned*: commits of its partition stop before it, so its records are read again.

**Tests:**
- `TestAckTracker_NeverCommitsPastAGap`: 200 seeds, units of 3 partitions completed in random
  orders, and after every completion the committable offset is exactly the end of the completed
  prefix.
- `TestRun_KillNineTwentyTimesThenRestart`: 20 SIGKILLs mid-run; after a restart every tick is
  stored once, with no gap, and counted once by the aggregates.

Processing is **at least once**: records after the last commit are read again after a crash or a
rebalance, and the stores dedupe them.

## Rebalances

The stream consumer uses the **cooperative-sticky** balancer, so a rebalance moves only the
partitions that change owner. It does not hold partitions between polls (unlike 05.01's
`BlockRebalanceOnPoll` consumer, which 05.07's bounded jobs can still use). The pipeline is its
`kafka.Rebalancer`:

- **Assigned:** the partitions start afresh, from their committed offsets.
- **Revoked:**
  - the partitions take no new batches (records of theirs polled before the revoke are dropped:
    their next owner reads them);
  - their in-flight batches have up to `FF_SHUTDOWN_TIMEOUT` to become durable;
  - then what is durable is committed synchronously (with its own 10 s deadline, so a drain that
    ran out of time still commits what it finished) and the partitions are forgotten, all before
    the new owner starts. The commit lock keeps a periodic commit from landing after the revoke,
    which could move the new owner's offset backwards.
- **Lost** (a fatal group error): nothing can be committed; in-flight batches finish but are
  ignored. `Lost` also takes the commit lock, so no commit after it carries the partitions.
- **Group timing:** the rebalance timeout is `max(60 s, FF_SHUTDOWN_TIMEOUT + 15 s)`, so a revoke's
  drain and commit fit inside it. The processor refuses a `FF_STREAM_SESSION_TIMEOUT` below the
  broker's 6 s minimum.

**`TestStaged_RebalanceUnderLoadLosesNothing`:** a second processor joins mid-load (40 000 ticks,
6 partitions). Every tick was stored (24 669 by the first, 15 331 by the second), the group's lag
reached 0 on every partition (none stuck), and the move caused **0 duplicates** (bound: 5 %).

## Graceful shutdown

On the first SIGINT/SIGTERM:

1. **Stop fetching.** The fetch stops polling; batches not yet handed on are abandoned.
2. **Drain.** The queues close and every queued batch is made durable, within
   `FF_SHUTDOWN_TIMEOUT` (30 s). At the deadline, the work in progress is cancelled (and not
   committed).
3. **Commit** synchronously what is durable (its own deadline, at most 10 s).
4. **Leave the group,** so the partitions move to another member at once.
5. **Flush the aggregator:** its loop stops and runs one last cycle in whatever is left of
   `FF_SHUTDOWN_TIMEOUT` (counted from the signal). Its dirty set is durable, so anything that
   cycle does not reach is recomputed on the next start.
6. **Close** the producer, the HTTP server and the pool.

The whole shutdown takes at most `FF_SHUTDOWN_TIMEOUT` plus the final commit's 10 s. Give the
orchestrator a grace period at least that long (with the defaults, 40 s; Kubernetes' default is
30 s).

**Exit codes:** 0 after a clean drain, 1 when the deadline cut it short (`processor.ErrDrainTimeout`).
A **second signal** exits at once with code 1; the next owner reads what was not committed.

**`TestRun_SIGTERMUnderLoadDrainsAndCommits`:** SIGTERM after 10 200 of 50 000 ticks. The processor
exited 0 within the timeout, and every partition's committed offset equalled the last offset it had
stored plus one. The package tests also run `goleak` (`TestMain`): no goroutine outlives a
shutdown.

## Configuration

| Key | Default | Meaning |
|---|---|---|
| `FF_STREAM_QUEUE_DEPTH` | `4` | Batches each stage worker's queue holds |
| `FF_STREAM_DECODE_WORKERS` | `2` | Decode workers |
| `FF_STREAM_PERSIST_WORKERS` | `4` | Persist workers: the concurrent-write limit |
| `FF_STREAM_COMMIT_INTERVAL` | `1s` | At most one periodic commit per interval |
| `FF_SHUTDOWN_TIMEOUT` | `30s` | The drain's bound, on SIGTERM and on a revoke |
| `FF_STREAM_SESSION_TIMEOUT` | `45s` | How long a dead processor keeps its partitions (broker minimum 6 s) |

## Limitations

- **A revoke longer than `FF_SHUTDOWN_TIMEOUT`** (a stuck database) commits only what was durable;
  the rest is read again. Keep the timeout below the group's rebalance timeout (60 s), or the broker
  removes the member.
- **Partition pinning:** a partition is handled by one worker, so one hot partition cannot use
  more than one persist worker.
- **Up to one commit interval** of processed records is read again after a crash.
- **Slow-DB test:** uses the repository's TCP proxy with injected latency (`testutil.Proxy.SetLatency`)
  rather than Toxiproxy (no new dependency).
