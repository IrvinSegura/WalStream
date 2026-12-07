# ADR-0005: Partitions by primary key, retries with backoff and dead letter queues per sink

- Status: Accepted; amended by [ADR-0008](0008-running-as-a-service.md) and [ADR-0012](0012-group-commit-for-sinks-that-fall-behind.md)
- Date: 2026-11-24

## Context

ADR-0004 left one ordered queue and one thread per sink, and a sink that failed stopped the whole
stream. This decision adds real sinks (a JSON Lines file, a webhook, Redis Streams), which raises:

1. **Transient failures.** A webhook answers 503 or times out; a disk fills up for a minute.
   Stopping the stream for that is too strict.
2. **Poison batches.** Some batches fail every time (a 400 for a payload the receiver rejects).
   Retrying them forever stops the slot, and PostgreSQL keeps WAL until the disk fills.
3. **Throughput.** One HTTP request at a time per sink caps a webhook at one round trip per
   transaction.
4. **Order.** Consumers that keep a copy of the data need the changes of each row in commit order,
   and the position confirmed to PostgreSQL must still never pass an undelivered change.

## Decision

- **Delivery rules live in the dispatcher, not in each sink.** A `SinkConfig` pairs a `Sink` with
  its partitions, maximum batch size, `RetryPolicy` and optional `DeadLetterQueue`. Sinks only
  deliver a batch or throw; `SinkException` now says whether the failure is `retryable`.
- **Retries:** a retryable failure is retried up to `maxAttempts`, with exponential backoff
  (doubling from `initialDelay` to `maxDelay`) and equal jitter (a random pause between half and
  all of it), so sinks that failed together do not retry in lockstep. The pause is interruptible:
  closing the dispatcher does not wait for it.
- **Dead letters:** a batch whose retries run out, or that fails with a non-retryable error
  (including a `RuntimeException` such as an invalid `json` value), goes to the sink's dead letter
  queue, and that counts as delivered: the stream goes on and the position moves past it. Without
  a dead letter queue, or if writing to it fails, the stream stops as before.
  `JsonLinesDeadLetterQueue` writes one line per event with the sink, the error, the attempts, the
  time and the event itself (or `null` plus its id when the event cannot be written as JSON),
  forced to disk before returning.
- **Batches:** `maxBatchSize` splits a large transaction into calls of at most that many events,
  delivered in order. Each batch is retried and dead-lettered on its own, so a dead letter queue
  holds exactly the events that failed. Small transactions are not merged into one call yet.
- **Partitions:** with `partitions > 1`, each event goes to partition
  `hash(table, key) mod partitions`, and each partition has its own bounded queue and virtual
  thread. The changes of one row always land in the same partition, so they keep commit order.
  A transaction becomes a **barrier**, delivered whole by one partition after every partition
  reached it and before any of them goes on, when one of its events cannot be placed safely:
  - a `TRUNCATE` (no key, affects every row);
  - an update whose old row hashes to another partition (its key changed; with
    `REPLICA IDENTITY FULL`, where the key is the whole row, any change can do this);
  - a row with unchanged TOAST values whose key covers every column it sent (a `FULL` key missing
    those columns would not hash like the row's other changes).
- **Delivery progress** (called a watermark when this was written; ADR-0013): each sink tracks its in-flight transactions in commit order with the number of
  parts each was split into (`DeliveryProgress`). Its position is the end of the last
  transaction that, with every one before it, has all its parts delivered. `OffsetTracker` still
  takes the minimum across sinks, so the rule of ADR-0004 holds: nothing is confirmed before every
  sink delivered it and everything before it.
- **Sinks:**
  - `JsonLinesFileSink` appends and forces each batch to disk (`fsync`) before returning (since
    ADR-0012, a sink that falls behind gets the queued transactions as one group, with one
    `fsync`). A failed append is cut back; on open, an unfinished last line left by a crash is cut off (it was never
    acknowledged, so it streams again).
  - `WebhookSink` POSTs `{"events":[...]}` with `java.net.http.HttpClient`, signed with
    HMAC-SHA256 over `<timestamp>.<body>` in a `WalStream-Signature: t=...,v1=...` header, so a
    receiver can check origin, integrity and freshness. 2xx is delivered; 408, 425, 429, 5xx,
    timeouts and connection errors are retryable; any other answer is not. Redirects are not
    followed, so a signed batch never reaches another host. URLs with credentials are rejected,
    and the URL stays out of error messages (its query may hold a token). Secrets are at least
    16 bytes.
  - `RedisStreamSink` (Lettuce) adds each event with `XADD` to a stream per table (a key template
    with `{db}`, `{schema}` and `{table}`), with fields `id`, `op`, `table` and `event`, optionally
    trimmed with `MAXLEN ~`. Commands are pipelined and the batch waits for every
    acknowledgement.

## Alternatives considered

- **Retries inside each sink.** Every sink would reimplement backoff, and a dead letter queue
  would need to know each sink's internals.
- **Retry forever, no dead letter queue.** Never skips an event, but one poison batch stops the
  slot for good and PostgreSQL keeps WAL until the disk fills. Still available: give no dead
  letter queue and a large `maxAttempts`.
- **Partition by table only.** Simpler and never needs barriers, but a single busy table gets no
  parallelism at all.
- **Ignore key changes and `FULL` identity.** Faster, but a row whose key changes can have its
  new version overtaken by an older change of the same row in another partition.
- **Redis entry ids derived from the LSN** (`<commit LSN>-<index>`), so that Redis itself rejects
  a replayed entry. Exactly-once for free with one partition, but with several, entries of one
  stream arrive out of order and Redis rejects them too, and consumers lose time-based ids. Ids
  stay Redis's own and consumers drop duplicates by the `id` field, as with every other sink.
- **WireMock** for webhook tests. The JDK's `HttpServer` covers status codes, signatures and an
  unreachable endpoint without another dependency.

## Consequences

- A partitioned sink is called from several threads and must be thread-safe; all the sinks in
  `walstream-sinks` are.
- With partitions, a consumer can see part of a transaction before the rest, and transactions of
  different rows in a different order than they committed. Only per-row order is kept.
- Tables with `REPLICA IDENTITY FULL` turn many updates into barriers: correct, but with little
  parallelism. Tables with a primary key are the intended case.
- A dead-lettered event is confirmed to PostgreSQL: from then on the dead letter file is the only
  copy outside the database. It must be watched (metrics come with ADR-0008) and replayed by hand.
- Delivery of a batch that partially succeeded (a webhook that applied it but timed out) is
  retried whole: more duplicates, still at-least-once.
- On a clean stop, a barrier only half queued keeps the drain waiting until its timeout; what is
  not delivered then streams again.
- The sinks were available to the library (`CaptureEngine` with `SinkConfig`s) before anything
  could configure them; since ADR-0008 `walstream run` configures them from YAML, while `watch`
  still prints to stdout.
- Lettuce brings Netty and Reactor into `walstream-sinks`. If that weight matters, the Redis sink
  can move to its own module.

## Updates

- A Redis batch is now one Lua script, run atomically: either every entry is added, in order, or
  none is, so a retry never leaves part of a batch before a later change. The Redis sink lives in
  its own module, `walstream-sinks-redis`, with Lettuce's Netty and Reactor.
- "Watermark" in this ADR means a sink's delivery progress, now `DeliveryProgress`; the word is
  kept for the table snapshot's WAL messages (ADR-0011, ADR-0013).
