# Event publishing to Kafka

How workflow and task events reach Kafka (task 05.08, FR-KAFKA-03, FR-WF-15, ADR-009). The outbox, the relay loop and the SSE stream are in [`events.md`](events.md); the envelope and topics are `00E` §7.

Code: `kafkapub.Publisher`, `kafkapub.NewProducer` and `kafkapub.Deduper` (`internal/events/kafkapub`), `outbox.RelayLoop` (`internal/outbox`), and `cmd/flowforge-eventtail`.

## Turning it on

Set `FF_EVENT_PUBLISHER=kafka` on the scheduler, with the `FF_KAFKA_*` settings ([configuration](../configuration.md)). The default stays `log`, so nothing needs Kafka in development. The topics come from `make topics`.

## A pass of the relay

```mermaid
flowchart LR
  A["tx 1: assert epoch, read up to 500 unpublished rows in id order"] --> B["Publish, no transaction open, bounded by 10 s"]
  B --> C["sort each row: delivered / held back / failed"]
  C --> D["permanent failure on its last attempt: send to flowforge.dlq"]
  D --> E["tx 2: assert epoch, mark delivered, count attempts, mark dead"]
```

- **Records:** the value is the stored envelope, unchanged. The key is the run id (the aggregate id for cluster events). Headers: `event_id`, and `traceparent` when the envelope has a `trace` (the state change's trace, not the relay's).
- **Validation:** each envelope is checked against `envelope.v1` and `flowforge_event.v1`, and against Kafka's record size, before anything is sent.
- **Acknowledgement:** `acks=all` with an idempotent producer.

## Guarantees

- **At least once.** A row is marked only after Kafka acknowledged it. A crash between publish and mark, a lost acknowledgement, a publish cut off by its timeout, or an overlap of two relays during a leadership change publishes rows again, with the same `event_id`.
- **Ordered per run, after deduplication.** A run's rows are published in outbox id order, and none counts as delivered while an earlier one of that run has not been. Two *concurrent* transactions of one run may still be published in commit order ([`events.md`](events.md#failure-semantics)); events that depend on each other cannot.
- **One run does not block another.** Only the failing run is held back: every other delivered row is marked, wherever it is in the batch.
- **Workflows do not depend on Kafka.** Events are recorded in Postgres; during an outage the outbox grows and runs go on.

Why there is no row lease (`locked_until`): a second relay would skip a run's leased rows and publish its later ones first. Without a lease, overlapping relays publish the same rows in the same order, which costs only duplicates. The epoch is asserted in both transactions, so a deposed leader marks nothing (ADR-003).

## When publishing fails

| Failure | What happens |
|---|---|
| Kafka unreachable, no leader, timeout (transient) | Nothing of the failed runs is marked; each tried row's `attempts` goes up; the loop retries with backoff (up to 30 s) for as long as it lasts. Never dead-lettered: the DLQ is on the same Kafka |
| Invalid envelope or too large for Kafka (permanent) | The run is held at that row. On its `FF_OUTBOX_MAX_ATTEMPTS`-th permanent failure (10) the row is dead-lettered, and the run continues without it |
| The dead letter itself cannot be sent | The row stays; dead-lettering is retried on the next pass |
| Shutdown during an outage | The publish ends within its timeout. `kafkapub.NewProducer` lets a done context fail records already sent but not answered; by default franz-go waits for them for as long as Kafka is away |

`attempts` counts every failed attempt of a row; `permanent_attempts` counts only the permanent ones, and only those lead to a dead letter. So an outage does not use up a row's tries.

**A failing run does not slow or starve the others.** Its rows are left out of the next reads until the relay has read everything else, so they cannot fill every batch. They are left out by run, never by id, so a row that commits late is still read before its run's later rows. The relay backs off only when a whole batch failed; while anything is delivered it keeps its normal tick.

### Dead letters

A dead letter on `flowforge.dlq` (14 days) has the original envelope as its value, the run id as its key, and the headers `event_id`, `dlq_reason`, `source_topic` and `attempts`. An envelope too large for Kafka (for the client, or for the DLQ topic's own limit) is sent without its value, with `value_dropped: too_large`. The outbox row keeps `dead_at`, `attempts`, `permanent_attempts` and `last_error` until retention prunes it (3 days):

```sql
SELECT id, event_id, topic, key, attempts, permanent_attempts, last_error, dead_at FROM outbox WHERE dead_at IS NOT NULL ORDER BY id LIMIT 50;
```

A crash between sending a dead letter and marking the row sends it again: dedupe the DLQ on `event_id` too.

## Metrics

- `flowforge_outbox_backlog` and `flowforge_outbox_oldest_age_seconds`: unpublished rows and the oldest one's age, refreshed after each pass. They rise during an outage.
- `flowforge_outbox_publish_failures_total`: publish calls that failed, wholly or in part.
- `flowforge_outbox_dead_letters_total`: rows moved to the DLQ.
- `flowforge_outbox_publish_lag_seconds`: row creation to publication.

## Consuming

Dedupe on `event_id`, validate with `envelope.v1`, and commit a batch only after handling it. `kafkapub.Deduper` remembers the last N event ids in memory; a reader that needs the guarantee across restarts stores event ids durably, for example in a unique column.

`cmd/flowforge-eventtail` is the reference consumer:

```bash
go run ./cmd/flowforge-eventtail              # both event topics, one line per event
go run ./cmd/flowforge-eventtail -json        # the envelopes, one JSON document per line
```

It uses consumer group `flowforge-eventtail` (`-group` changes it), which starts at the oldest event and then resumes after its last commit.

## Limitations

- **A run held at a bad row** is late by `FF_OUTBOX_MAX_ATTEMPTS` tries of it.
- **An unresponsive partition slows the others:** a publish that waits for it takes up to the 10 s timeout, for the whole batch.
- **A large outage backlog recovers in steps:** runs that just failed are tried again once the rest has been read.
- **A dead-lettered event is missing from its topic:** consumers see a gap in the run's history.
- **An outage updates up to 500 rows a pass** to count attempts.
- **The deduper is in memory** and bounded.

## Tests

- `TestRelayKafka_*` (`internal/events/kafkapub`, real Kafka and Postgres): delivery and order, a crash after publish, an outage that cuts live connections and then recovers, and a dead letter that holds only its run.
- `TestWorkflowEventsReachKafka` and `TestKafkaOutageDoesNotAffectWorkflows` (`test/e2e`, real binaries).
- `TestRelay_*` (`internal/outbox`) and `TestPublisher_*`, `TestDeduper_*` (unit).
