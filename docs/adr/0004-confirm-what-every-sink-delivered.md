# ADR-0004: Confirm only what every sink delivered, and keep the connection alive under backpressure

- Status: Accepted
- Date: 2026-11-24

## Context

Until now (ADR-0003), `watch` printed each transaction on the thread that reads the replication stream
and never confirmed a position, so every run streamed the same changes again. This decision makes the
slot advance without ever losing a change, which raises four questions:

1. **What to confirm, and when.** Confirming a position tells PostgreSQL it may discard the WAL
   before it and that the next run resumes after it. Confirming something not yet delivered loses
   it on a crash.
2. **Several sinks.** A webhook and a file deliver at different speeds; a position is only safe
   once the slowest one has it.
3. **Slow sinks.** While the reading thread waits, nobody answers PostgreSQL, which closes a
   replication connection it hears nothing from for `wal_sender_timeout` (60 s by default).
4. **Where the position lives.** The slot already stores `confirmed_flush_lsn`; the original design also
   sketched an `OffsetStore` (a file or a table).

## Decision

- **The slot is the only durable offset.** PostgreSQL persists `confirmed_flush_lsn` with the
  slot and resumes there; there is no local offset store, which could disagree with it. The
  original design's `OffsetStore` waits for the exactly-once JDBC sink, which has to store positions
  next to the data.
- **The position confirmed is a transaction's end LSN** (from its `Commit`), and only once every
  sink delivered that transaction and all before it. On restart PostgreSQL skips every
  transaction that committed before the confirmed position and streams the rest again, with the
  same event ids (ADR-0003): duplicates, never gaps.
- **`OffsetTracker`** (new `walstream-offsets` module) keeps, per sink, the end of the last
  transaction it delivered; the safe position is the lowest. Every sink is registered up front at
  `0/0`, so a sink that has not reported yet holds the position back. (The original design's sketch took
  the minimum over the sinks that had reported, which would confirm past a sink that delivered
  nothing.)
- **`SinkDispatcher`** gives each sink a bounded FIFO queue of transactions (32 by default) and a
  virtual thread that delivers it in commit order, so a sink's position always covers everything
  before it. Transactions with no changes go through the queues too, so positions advance in
  order, but the sink is not called. A sink that throws stops the whole stream; retries and the
  dead letter queue are ADR-0005.
- **Positions flow without the reader's help.** A sink thread reports a delivery, the tracker
  recomputes the minimum and `ReplicationSource.confirm` records it; the reading thread sends it
  at most every 200 ms while messages keep coming (one status update per transaction would cost a
  network write on the reading thread each), and at once when the stream is idle, so the last
  transaction before a quiet period is confirmed too. After an error other than a broken
  connection, the last confirmed position is still sent.
- **Backpressure stops reading, never answering.** The reader offers a transaction with a 200 ms
  timeout; between attempts it calls `StreamControl.keepAlive()`, which sends the confirmed
  position if it moved, or a plain status update at least once a second. `ReplicationSource`
  takes a `MessageHandler` that receives that control alongside each message.
- **A clean stop drains.** `stop()` (Ctrl+C, `--limit`) stops reading, waits up to 3 s for the
  queued transactions to be delivered (still sending keepalives), sends the last confirmed
  position and closes. What is still queued after that is not confirmed and streams again.
- **The `Sink` SPI** (`walstream-core`) delivers a whole `TransactionBatch`; returning means it is
  as durable as the sink can make it. `StdoutSink` implements it: its lines are flushed to the
  operating system before it returns.
- **`CaptureEngine`** (new `walstream-engine` module) wires the source, the decoder, the
  assembler, the dispatcher and the tracker. The original design called this `walstream-server`; that name
  is kept for the process with configuration, admin API and metrics (ADR-0008), which will depend
  on the engine.
- **`walstream watch --confirm`** runs the engine with confirmation on. `watch` without it
  confirms nothing, as before, but now also runs on the engine, so a terminal that stops reading
  no longer gets the connection dropped. `dump` still prints on the reading thread.

## Alternatives considered

- **Confirm a position as soon as its message is read.** Simple and duplicate-free, but a crash
  between reading and delivering loses the transaction: at-most-once.
- **A local offset file, as a second source of truth.** Lets WalStream start from its own
  position, but the slot still retains WAL from its own, and the two can disagree after a crash
  between writing one and the other.
- **Deliver on the reading thread** (as in ADR-0003). No queues, but a sink slower than
  `wal_sender_timeout` gets the connection dropped, and every sink waits for the slowest.
- **Block on a full queue (`put`).** Bounded memory, but no keepalives while blocked: the same
  dropped connection.
- **Unbounded queues.** No waiting at all, but a stalled sink makes memory grow until the JVM
  dies.
- **A watermark (delivery progress, ADR-0013) per transaction now.** Needed once a sink delivers partitions in parallel and
  finishes out of order (ADR-0005); with one ordered queue per sink, a single position per sink is
  exact.
- **Confirm the server's keepalive position when nothing is in flight**, so the slot advances in
  a database whose writes all go to unpublished tables. Deferred to the heartbeats of ADR-0008,
  which advance it through the publication instead of trusting that nothing is pending (and,
  since ADR-0009, also prove the connection alive).

## Consequences

- At-least-once: after a crash, every transaction delivered by some sink but not yet confirmed
  is delivered again. Consumers drop duplicates by event id. The restart chaos test
  (`CrashRecoveryIT`) kills a real `walstream watch --confirm` process at random moments while
  transactions commit, restarts it, and checks that every change arrived and that the output,
  deduplicated and replayed, equals the table.
- A stalled or failing sink stops the slot from advancing, so PostgreSQL keeps WAL for it. That
  must show up in the lag metrics of ADR-0008; `max_slot_wal_keep_size` caps the damage.
- Queue capacity counts transactions, not bytes: 32 very large transactions per sink can take a
  lot of memory, and a single transaction larger than the heap crashes WalStream on every
  restart without the slot ever moving past it. A bound in bytes can come with batching
  (ADR-0005); splitting large transactions needs protocol 2 streaming.
- The CLI gives `StdoutSink` a writer on file descriptor 1 rather than on `System.out`, which, as a
  `PrintStream`, swallows write errors: a full disk or a closed pipe must fail the delivery, not
  get confirmed.
- `CaptureEngine` takes its stream through a small package-private `ChangeSource` interface, so
  its rules (limit, drain, failure, confirmation) are unit-tested against a scripted stream.
- After a crash the server keeps the old connection until it notices it is gone (at once for a
  killed process on the same host, up to `wal_sender_timeout` for a lost network). A restart in
  that window fails with "slot is active". Retrying with backoff belongs with the server process.
  A network lost without the connection being closed is detected on WalStream's side by
  ADR-0009.
- The engine does not close its sinks; whoever created them does.

## Updates

- A restart that finds the slot still active now waits for it, up to 90 s, instead of failing.
- "Watermark" here means a sink's delivery progress, now `DeliveryProgress` (ADR-0013); `safeLsn`
  is now `deliveredLsn`.
