What every row checks, beyond its own observations:

- **No loss, no double count:** the batch's rows in `market_ticks` (its symbols and time range) equal its 6000 ticks, and so do their distinct event ids.
- **Convergence:** the dirty set is empty and the digest of the stored 1m and 5m windows equals `testdata/golden/market-data-hourly.sha256`, the digest `marketdata.CanonicalSpec` pins without Docker.
- **Bounded memory:** the stage queues never held more than 16 batches (4 queues of `queueDepth` 4) and the heap grew by at most 64 MiB. Scenario 1 reads the queue depth from the processor's `/stats`; its heap is another process and is not sampled.

Levels:

- **process** (scenario 1) runs the real `flowforge-processor` binary and kills it with SIGKILL.
- **in-process** scenarios compose the processor as `cmd/flowforge-processor` does. The database faults go through the test proxy (`testutil.Proxy`). The broker restart is a dialer that drops every connection of the processor's Kafka clients and refuses new ones; the clients see what a restarting broker does to them, but the broker itself keeps its state.

Scenario 3 cuts the database once most of the batch is already queued, so the queues do not fill and the fetch need not pause: it shows failed writes retried and nothing committed past them. Backpressure itself is scenario 9's, where it engages.

Not covered: a real broker restart (container level, the broker losing its in-memory state), and runs longer than one batch. Both are follow-ups for a container-level variant.
