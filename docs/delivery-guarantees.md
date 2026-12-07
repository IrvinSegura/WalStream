# Delivery guarantees

WalStream delivers every committed change **at least once**: a crash at any moment can repeat
changes, never skip one. This page explains how, and what a consumer has to do about the
repeats. The design is recorded in [ADR-0004](adr/0004-confirm-what-every-sink-delivered.md) and,
for retries, dead letters and partitions, [ADR-0005](adr/0005-partitions-retries-and-dead-letters.md),
for the initial snapshot, [ADR-0006](adr/0006-initial-snapshot-with-an-exported-snapshot.md), and for
snapshots of one table while streaming, [ADR-0011](adr/0011-incremental-snapshots-with-watermarks.md).
The `jdbc` sink goes further and lands each change in its destination exactly once
([ADR-0014](adr/0014-exactly-once-into-a-postgresql-table.md)); see "Exactly once into PostgreSQL".

## The position PostgreSQL keeps

A logical replication slot remembers one position, `confirmed_flush_lsn`. PostgreSQL keeps the
WAL after it, and a new connection resumes there. WalStream moves it forward ("confirms") only
like this:

```text
            transaction read        delivered by every sink         confirmed to PostgreSQL
WAL ───────────────●─────────────────────────●──────────────────────────────●──────────▶
                   end LSN 100               slowest sink at 100            flush LSN = 100
```

- The position confirmed is the end of a transaction, so a transaction is replayed whole or not
  at all.
- Each sink delivers its own queue in commit order, so "sink X delivered up to 100" covers
  everything before 100. A partitioned sink delivers its partitions in parallel, so it keeps its
  delivery progress instead: it reaches 100 only once every part of every transaction up to 100 is
  delivered.
- The position sent is the lowest among the sinks. A sink that has delivered nothing yet holds it
  at the start.
- A sink "delivered" a transaction when its `deliver` call returned: for `stdout`, once the lines
  are flushed to the operating system; for a file, once they are forced to disk; for a webhook,
  once it answered 2xx; for Redis, once it acknowledged every `XADD`; for `jdbc`, once the
  destination committed. Writing a batch to the sink's
  dead letter queue also counts as delivered.

If WalStream dies anywhere between reading a transaction and confirming it, PostgreSQL streams
that transaction again on the next run.

## Duplicates

What can repeat after a crash is what some sink delivered but was not yet confirmed: the
transactions in flight, plus whatever faster sinks delivered while waiting for the slowest one.
A repeated change has the same `id` (`<commit LSN>:<index in the transaction>`) and the same
content, so a consumer keeps the ids it has applied, or makes applying idempotent, for example
an upsert by primary key that ignores an older `id`.

A Kafka consumer finds the id in the `walstream.id` header of each record. Its records are keyed
by primary key, so within a partition a repeat always comes after the first copy, never between
a row's later changes (ADR-0016).

## Exactly once into PostgreSQL

The `jdbc` sink inserts the events of each delivery and the id of the last one in a single
transaction of the destination database. Each delivery first locks the sink's row of the
positions table and skips every event at or before it, so a replay after a crash, a retry, or a
second instance writing as the same sink never inserts an event twice, and the inserts and the
position can never disagree. Skipping by position relies on commit order, so a `jdbc` sink takes
one partition only, and an event that still arrives out of order stops the stream rather than be
skipped. Since a dead-lettered batch lets the next delivery move the offset past it, the sink
retries by default and dead-letters only the batch's own errors (bad data, a violated
constraint); a dropped table or a revoked privilege stops the stream instead. The slot itself is still confirmed at least once: the other sinks still see repeats.

## Failures, retries and dead letters

A sink that fails with a retryable error (a timeout, a connection error, HTTP 408, 425, 429 or
5xx, a write error on a file) gets the same batch again after a pause that doubles each time,
with jitter, up to its maximum number of attempts. When those run out, or the error is not
retryable (HTTP 400, an invalid value), the batch goes to the sink's dead letter queue and the
stream goes on. Without a dead letter queue, the stream stops and nothing from that batch on is
confirmed. A *fatal* failure stops the stream even with a dead letter queue: the file sink raises
one once its file may be damaged (an `fsync` failed, or a failed write could not be cut off), since
dead-lettering every later batch would only move the slot past them. A restart reopens the file
and cuts off any unfinished line.

A dead-lettered event is confirmed to PostgreSQL, so the dead letter file is then its only copy
outside the database: watch it, and replay its `event` objects once the cause is fixed.

## Groups

A sink that implements `GroupCommitSink` (the file sink) and falls behind gets the transactions
already waiting in its queue in one call, which the file sink appends with a single `fsync`. The
guarantee is the same as for one transaction: the whole group is on disk before any of its
positions is reported, and if the group fails, none of it counts as delivered and each
transaction is delivered again on its own, with its own retries and dead letters. A group never
crosses a barrier, and positions are still reported transaction by transaction, in order. The
design is in [ADR-0012](adr/0012-group-commit-for-sinks-that-fall-behind.md).

## Order

With one partition (the default) a sink gets each transaction whole, in commit order. With
several, the changes of each row stay in commit order, but a consumer can see part of a
transaction before the rest. A `TRUNCATE`, or a change that moves a row between partitions (its
key changed), is delivered after everything before it and before anything after it.

## The initial snapshot

With `watch --snapshot` and no slot yet, WalStream creates the slot together with an exported
snapshot of its consistent point, reads every published table in that snapshot, and delivers each
row as a `READ` event (`op: "r"`) before streaming. Every transaction committed before the
consistent point is in the snapshot, every one after it is streamed, so with concurrent writes
the snapshot plus the stream equal the table: nothing is missed and nothing is seen twice.

- Snapshot event ids are `<consistent point - 1>:<n>`: they sort before every streamed id and
  never clash with one.
- Only one process takes the snapshot of a slot at a time; a second one fails at once.
- A snapshot is finished only when every sink has delivered its last row. Until then a marker
  slot, `<slot>_snapshot`, records that it is not. A run with `--snapshot` that finds the marker
  drops the slot and starts the snapshot over; a run without `--snapshot` refuses to stream,
  since the slot would skip the rows not yet delivered.
- A snapshot interrupted by a crash, a stop or a failed sink is therefore repeated whole: rows
  can be delivered twice, the second time with new ids (the new snapshot has another consistent
  point), so consumers should apply snapshot rows as upserts by key rather than dedupe them by id.

## Snapshotting one table while streaming

`POST /snapshots?table=schema.name` on the admin API reads one published table again without
stopping the stream or touching the slot. The copy cannot be taken at one point of the stream, so
it is taken in primary-key chunks of 1,024 rows, each placed in the stream between two watermarks:

```text
stream  ──●──────────●───────●──────────────●────────●──▶
          low         change   chunk read     high     later changes
          watermark   to row 7 (sees row 7?)  watermark
                                                ▲ chunk delivered here, minus row 7
```

- The low and high watermarks are logical messages, `pg_logical_emit_message(true,
  'walstream.snapshot', 'low:<window id>')` and `high:`, each committed as its own transaction, so
  each reaches the stream at an exact point among the other commits.
- While a window is open, WalStream records the keys of the table that the stream changes, and
  by which transaction. At the high watermark, the chunk rows changed by a transaction the
  chunk's snapshot (`pg_current_snapshot()`) could not see are dropped, because their newest state
  already went out through the stream, and the others are delivered right there, before anything
  that committed later. A chunk therefore never delivers a row older than a change already
  delivered, and a row whose change the chunk saw keeps its large unchanged values, which the
  stream's `UPDATE` left out.
- PostgreSQL writes a commit record before the transaction becomes visible to new snapshots, so a
  transaction just before the low watermark can still be invisible to the chunk. The window is
  therefore opened before the low watermark is written, and judges those transactions the same
  way.
- Chunk rows are `READ` events (`op: "r"`, `source.snapshot: true`) with ids `<high watermark's
  commit LSN>:<n>`, which sort among the streamed ids where the rows were delivered. The batch ends
  at the high watermark's end, so the slot is confirmed past it only once every sink has the
  chunk: still at least once. With partitions, `READ` events go to their key's partition like any
  other change, so each row keeps its order.
- Consumers receive rows they may already have; apply `READ` events as upserts by key. A table
  snapshot is `FINISHED` only once every sink delivered its last chunk. A stopped or failed one,
  or one cut short by a restart, is not resumed (the stream goes on); request it again.

## Slow sinks and the connection

PostgreSQL closes a replication connection it hears nothing from for `wal_sender_timeout` (60 s
by default). When a sink's queue is full, WalStream stops reading the stream but keeps sending
status updates at least once a second, so a sink can stall for as long as it needs. Meanwhile the
slot does not advance and PostgreSQL keeps the WAL: set `max_slot_wal_keep_size` so that a sink
stalled for days cannot fill the disk.

A sink paused through the admin API (`PUT /sinks/{name}/paused`) behaves like a stalled one: its
queue fills, reading stops for every sink and the slot holds its position until it is resumed.
Nothing is lost or skipped; the paused sink receives everything once resumed.

## Quiet tables

Since PostgreSQL 15, a transaction that touches only unpublished tables is not sent to the slot
at all. If only those tables change, WalStream receives nothing to confirm, the slot does not
advance and the WAL grows without bound. Every `heartbeat.interval` (30 s by default), `walstream
run` writes a logical message with `pg_logical_emit_message(true, 'walstream.heartbeat', slot)`.
The message passes through the slot as its own transaction, produces no event and is confirmed
like any other once every sink has delivered everything before it, which moves the slot past the
unpublished writes. A failed heartbeat is logged, counted and shown in `/status` as
`heartbeatFailure`; the stream goes on. On a read-only server (a standby), which cannot write
them, heartbeats stop for the run and `/status` says why. `watch --confirm` writes heartbeats too.

## Network failures

WalStream does not reconnect by itself: a broken connection fails the run, with exit code `1`,
and whatever supervises it (systemd, Kubernetes, `restart: on-failure` in compose) starts it
again, which resumes from the confirmed position. A connection that is closed or reset fails at
once. A network that drops packets without closing anything is harder: from WalStream's side it
looks exactly like a quiet database, and status updates still leave without an error. Heartbeats
settle it. While they are on, something reaches the stream at least every `heartbeat.interval`,
so a stream that receives nothing at all for `heartbeat.silenceTimeout` (5 minutes by default, at
least twice the interval) is suspect. WalStream then asks the server, on a separate short-lived
connection, whether its own replication connection still holds the slot. If it does, the server
is only busy (decoding a large transaction, or unable to write heartbeats) and the wait starts
over; if the question cannot be asked or the answer is no, WalStream aborts the connection and
fails the run with SQLSTATE `08006`. Time spent waiting on a slow or paused sink does not count.
Without heartbeats (`watch` without `--confirm`, or `heartbeat.interval: 0s`) the check works the same, and simply
asks the server once per timeout while the database is quiet; `heartbeat.silenceTimeout: 0s` turns it
off. The design is in [ADR-0009](adr/0009-a-silent-connection-fails-the-run.md).

Latency and jitter only slow the stream down: transactions still arrive whole and in commit
order.

## Stopping

On Ctrl+C or `--limit`, WalStream stops reading, waits up to 3 seconds (by default) for the sinks
to deliver what is already queued, confirms it and disconnects. If a sink fails, what was
delivered before the failure is still confirmed. A kill (`kill -9`, a power cut) skips all of
that, which is fine: the next run streams the unconfirmed transactions again.

While transactions keep arriving, the confirmed position is sent at most every 200 ms rather
than after each transaction; when the stream goes quiet it is sent at once. A crash therefore
replays up to 200 ms more than strictly needed.

## Several instances on one slot

With `highAvailability` (ADR-0015), only the instance holding the slot's advisory lock streams;
the others wait. A new leader starts from the slot's confirmed position, so a change of leader
is a restart: it may deliver again what the old leader delivered but had not confirmed, with the
same ids. A leader that loses the lock stops reading, delivers and confirms what it had queued,
and exits. PostgreSQL never streams a slot to two connections, so two leaders never read at once.

## How it is tested

- `OffsetTrackerTest` and `SinkDispatcherTest`: the minimum across sinks, order per sink, full
  queues, failures. `SinkDispatcherDeliveryTest`, `DeliveryProgressTest` and
  `EventPartitionerTest`: retries, dead letters, batches, order per row across partitions, a
  partition ahead that does not move the position, and barriers.
- `WebhookDeadLetterIT`: a webhook that answers 500 to one transaction gets it three times, then
  it lands in the dead letter file, and the slot is confirmed past it.
- `SafeConfirmationIT`: with a fast sink and a held one, the slot does not move until the held
  one delivers; a sink held for three times `wal_sender_timeout` does not lose the connection.
- `SnapshotIT`: 20,000 rows are copied while a writer keeps inserting, updating and deleting;
  the sink is held until the slot exists and more transactions have committed. Replaying the
  snapshot and then the stream, in order, must account for every change exactly (an insert of a
  new row, an update or delete of an existing one) and end equal to the table. Removing the
  `SET TRANSACTION SNAPSHOT` makes it fail. It also checks that an unfinished snapshot blocks
  streaming and is started over, that a second process cannot take the same snapshot, that every
  type reads the same in the snapshot as in the stream (even with a cast to text the type's owner
  wrote), that a child table is read once, under its own name, that row-level security fails
  the snapshot rather than hiding rows, that a publication's row filter and PostgreSQL 18 stored
  generated columns are honored, and that three readers copy five tables in one snapshot.
  `PublishedTablesTest` covers which columns are sent.
- `SnapshotWindowTest` and `TableSnapshotTest`: which chunk rows survive (changes inside the
  window, key changes, truncates, unknown keys, changes before the low watermark the chunk could
  or could not see), where the chunk goes in the stream, chunk after chunk by key, foreign
  watermarks, failures and stops. `IncrementalSnapshotIT`: a table of 3,000 rows that the slot
  never streamed is snapshotted in chunks of 100 while three writers keep inserting, updating and
  deleting, to a sink with four partitions. Every event, applied as it arrives (`READ` as an
  upsert), must leave exactly the table. Disabling the drop of changed rows makes it fail. A
  `citext` key is read in its own order, one row per chunk, with no row skipped.
- `TransactionReaderTest`: a transaction, or a logical message, past `maxTransactionBytes` fails
  the run with a message that names the limit. `RedisStreamSinkIT`: a batch whose second stream
  key holds a string adds nothing, and once fixed the whole batch is added once.
  `ReplicationSourceIT`: a run that finds the slot still held waits for it to be released.
- `JdbcSinkIT`: a run that delivers everything but confirms nothing is followed by one that
  replays all of it, and the destination holds each event once, in commit order. Two instances
  writing as the same sink at once, delivering each transaction at the same moment or in groups
  of different sizes, insert each event once; a connection the server terminates is retried on a
  new one.
- `HeartbeatIT`: with heartbeats every 200 ms and a role that is not a superuser, the slot's
  confirmed position moves past writes to an unpublished table.
- `CrashRecoveryIT`: `walstream watch --confirm` runs as a separate process writing to a file
  while random transactions of inserts, updates and deletes commit. It is killed at random
  moments (SIGKILL; TerminateProcess on Windows) and restarted, 10 times by default:

  ```bash
  ./gradlew :walstream-integration-tests:test --tests '*CrashRecoveryIT' '-Pwalstream.chaos.restarts=100'
  ```

  The test passes when every committed change appears in the output, a change printed twice is
  printed identically, and the output, deduplicated by `id` and replayed in order, equals the
  table.
- `NetworkChaosIT`: Toxiproxy sits between WalStream and PostgreSQL, and between WalStream and a
  webhook. With 40 ms ± 30 ms of latency each way, every row arrives once and in commit order.
  With the connection dropped mid-stream, the run fails at once and the next one delivers every
  row (some twice, with the same id). With every packet silently dropped, the run fails after the
  heartbeat timeout instead of waiting forever; removing the timeout makes the test hang and
  fail. With the webhook's answers lost, WalStream retries, the webhook gets duplicates and every
  event, and nothing goes to the dead letter queue.

## Not covered yet

- `stdout` counts a transaction as delivered once its lines are handed to the operating system.
  With `watch --confirm | consumer`, lines still in the pipe when the consumer dies are lost
  although confirmed: pipe into something durable (a file), or use a real sink.
- A table snapshot remembers the last transactions streamed before its window opens, and drops
  a chunk row that one of them changed if the chunk's snapshot could not see it (ADR-0011). A
  transaction older than those it remembers (64 recent ones, of up to 1,024 events each), still
  invisible to the chunk, could in theory still bring an older row back. Not observed.
- The snapshot keeps a transaction open on the source for the whole copy, and an interrupted
  snapshot, initial or of one table, starts over from the first row. Its memory is bounded in
  rows (1,000 per fetch and reader, 1,000 more waiting between the readers and the handler with
  `snapshotReaders` above 1, 500 per batch), not bytes: rows of many megabytes need a larger heap.
- A transaction is held in memory whole until its commit, also when the server streams it in
  progress (protocol 2, `source.streamInProgress`), which only spares the server's disk and the wait
  after a large commit; the limit then counts every streamed transaction still open. `source.maxTransactionBytes`
  (an eighth of the heap by default) fails the run with a clear message before one exhausts the
  heap, but the slot still cannot get past it: raise the limit and the heap, or split the
  transaction at the source. Grant `EXECUTE` on `pg_logical_emit_message` only to the roles that
  need it, since one huge logical message counts the same. Splitting large transactions
  (protocol 2 streaming) is planned.

## Fixed since

- With more than one partition, an `UPDATE` whose key lacks a TOASTed primary-key column it did
  not change now becomes a barrier (see "Order"), so it can no longer land in another
  partition than the row's other changes.
- A restart that finds the slot still held by the old connection waits for it, up to 90 s,
  instead of failing.
- Each Redis batch is added by one Lua script, atomically: a retry adds it whole again, after the
  first copy, never part of it.
- The initial and table snapshots honor publication row filters and PostgreSQL 18 stored
  generated columns, and a table snapshot follows a key whose operator class an extension
  installed (`citext`).
