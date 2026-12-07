# ADR-0006: Initial snapshot with an exported snapshot and a marker slot

- Status: Accepted
- Date: 2026-11-25

## Context

A slot only streams changes made after it was created. A consumer that keeps a copy of the
tables (a search index, a cache) also needs the rows that already exist, and the copy and the
stream must meet exactly: a change missed between them is a gap that never heals; a change seen
in both is harmless with idempotent consumers, but a copy taken at the wrong moment can also
show a state the table never had.

Taking the snapshot is also the slowest thing WalStream does, so it will be interrupted: by a
stop, a failed sink, a lost connection or `kill -9`. After any of those, the next run must not
mistake a half-delivered snapshot for a complete one.

## Decision

- **One consistent point for both.** `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput (SNAPSHOT
  'export')` (`EXPORT_SNAPSHOT` before PostgreSQL 15) creates the slot and exports the snapshot of
  its consistent point. Every transaction that committed before that point is in the snapshot;
  every one after it is streamed. A second, regular connection imports it
  (`SET TRANSACTION SNAPSHOT`, read-only `REPEATABLE READ`) without the replication connection
  running anything else, which would end the export, and the replication connection is closed
  right after: the importing transaction holds the snapshot by itself.
- **Read like `pgoutput` would send.** Each table the publication lists is read through a cursor
  on a connection that never asks for binary results, so every value arrives as its type's output
  function writes it, the text `pgoutput` sends, and goes through the same `TypeConverter`. There
  is no `::text` cast: a cast can be a function written by whoever owns the type, and would run
  with WalStream's privileges. For the same reason the transaction sets `search_path` to
  `pg_catalog` and turns `row_security` off: a table with row-level security policies the role does
  not bypass fails the snapshot rather than silently returning fewer rows than `pgoutput`, which
  ignores policies, sends. Columns and key flags come from the catalog, in the snapshot, as the
  `Relation` message would give them: column lists are honored and generated columns left out.
  Tables are read with `ONLY`, since a child of an inheritance tree is published, and read, as a
  table of its own; a partitioned table published by its root is read whole.
- **No name resolved outside `pg_catalog`.** The reading connection, and the guard connection
  that holds the advisory lock and runs the publication, slot and marker queries, set
  `search_path` to `pg_catalog` before their first query, with a `SET`: it names no function, and
  as a session setting it wins over an `options` or `currentSchema` in the JDBC URL, which a
  startup option would not. Those queries bind names as `varchar`, for which `pg_catalog` has no
  exact `=`: an operator planted in `public` would otherwise match exactly and run as WalStream's
  role (CVE-2018-1058). The heartbeat, lag and liveness connections are pinned the same way. Only
  the reading connection turns `row_security` off. ADR-0011 does the same for its chunk reads.
- **Lock, then check.** All published tables are locked `ACCESS SHARE` at once, so their columns
  cannot change while read; the lock waits at most 10 seconds, so a migration that holds a table
  makes the snapshot fail instead of queueing the application's queries behind both. A `TRUNCATE`
  or a rewriting `ALTER TABLE` that committed between the export and the lock is not visible to
  the snapshot (PostgreSQL does not keep the old rows for it), so each table's storage in the
  snapshot is compared with its current one, and the snapshot fails if they differ. The server's
  `statement_timeout`, `idle_in_transaction_session_timeout` and `transaction_timeout` are turned
  off for the copy, which stays open, often idle while the sinks catch up, for as long as it
  takes.
- **Snapshot rows are `READ` events** (`op: "r"`, `source.snapshot: true`, `xid` 0, the snapshot
  time as commit time), in batches of 500 that go through the same transformer, dispatcher,
  partitions, retries and dead letter queues as streamed transactions.
- **Their ids sort just before the stream.** Every snapshot event id is
  `<consistent point - 1>:<n>`, numbered across the whole snapshot. The slot never streams a
  commit before its consistent point, so these ids cannot clash with streamed ones, and they sort
  before all of them; a later snapshot has another consistent point, so its ids differ too. Each
  batch ends at the consistent point, so delivering it confirms nothing the slot did not already
  start from.
- **A marker slot records that a snapshot is unfinished.** Before the slot is created, WalStream
  creates `<slot>_snapshot`, a physical slot that reserves no WAL. It is dropped only after every
  sink has delivered every snapshot row. A run with `--snapshot`:
  - slot exists, no marker: the snapshot was taken (or the slot predates snapshots); stream;
  - marker exists: the last attempt did not finish; drop its slot, if any, and start over;
  - neither: mark, create, read, deliver, unmark.

  A run without `--snapshot` refuses to stream while a marker exists, since the slot would skip
  every row the snapshot did not deliver. A failed or stopped attempt drops its own slot at once
  (waiting a few seconds for the server to release it), so it does not retain WAL, and keeps the
  marker. A slot with the marker's name that streams or retains WAL is not a marker (it may be a
  replica's), and is refused rather than dropped. A slot name too long for the suffix keeps its
  start and a hash of the whole name, so two long names never share a marker.
- **One snapshot per slot at a time.** While tables are read the slot is idle, so a second
  process would take it for an abandoned attempt and drop it. The snapshot holds a session
  advisory lock keyed by the slot name from start to end; a second process fails at once.
- **Refuse what cannot be copied faithfully.** Publications with row filters (PostgreSQL 15+)
  are refused before anything is created: applying the filter would mean running an expression
  read from the catalog as SQL. `--snapshot` cannot be combined with `--start-lsn`.

## Alternatives considered

- **Snapshot in the current transaction, then stream from the slot.** Without the exported
  snapshot the copy is newer than the slot's start: changes in between are streamed again on top
  of a copy that already has them, and a consumer briefly sees older values. Converges, but
  neither exact nor simple to reason about.
- **Incremental snapshots with watermarks (DBLog).** No long transaction and resumable per chunk,
  at the cost of writing watermark rows to a signal table in the source database. Worth it for
  very large tables; kept as a later extension.
- **Remember snapshot progress in a local file or an offsets table.** A file breaks the property
  that all of WalStream's state lives in PostgreSQL next to the slot; a table needs write access
  to the source database. The marker slot needs only the `REPLICATION` attribute WalStream
  already has.
- **A temporary slot for the snapshot.** It disappears with its connection, which is exactly the
  crash signal wanted, but it cannot be made permanent afterwards, so the stream would need a
  second slot created later, leaving a gap between the two.
- **Ids `<consistent point>:<n>`.** A commit record can start exactly at the consistent point and
  is then streamed, with ids that would clash.

## Consequences

- During the snapshot the slot retains WAL for every change made meanwhile, and one transaction
  stays open on the source for the whole copy (holding back vacuum). A long snapshot of a busy
  database needs WAL space and monitoring from the start.
- `TRUNCATE` and DDL on the published tables wait until the snapshot ends, and while one waits,
  PostgreSQL queues every later query on that table behind it, writes included. Migrations run
  during a snapshot should set a `lock_timeout`.
- Tables are read one after the other on one connection; reading them in parallel (several
  connections importing the same snapshot) is a later optimization.
- The marker takes one of `max_replication_slots` while a snapshot runs.
- An interrupted snapshot starts over from the first row: a large table that cannot be copied in
  one go needs the incremental approach.
- A snapshot can be repeated by dropping the slot; consumers then receive every row again, with
  new ids, as `r` events.
- Publishing generated columns (PostgreSQL 18's `publish_generated_columns`) is not supported: the
  snapshot leaves them out, as earlier versions do.

## Updates

- Row filters and stored generated columns are now honored: the snapshot reads `WHERE
  (<the publication's filter>)`, which PostgreSQL limits to built-in immutable expressions, and
  includes stored generated columns when the publication publishes them
  (`publish_generated_columns = stored`), as pgoutput does.
- `source.snapshotReaders` (1 to 16) reads tables in parallel: the copy exports its snapshot with
  `pg_export_snapshot()`, and each other reader imports it, locks the tables too and takes the
  next table not yet read. Rows reach the handler on one thread, through a bounded queue.
