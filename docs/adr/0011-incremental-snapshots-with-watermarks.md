# ADR-0011: On-demand snapshots of one table with watermarks

- Status: Accepted
- Date: 2026-11-26

## Context

The initial snapshot (ADR-0006) copies the published tables once, when the slot is created, in
the snapshot the slot exports. Once the slot exists that snapshot is gone, so it cannot copy a
table again while WalStream streams. Yet that is often needed: a consumer lost its copy of one
table, a table was added to the publication after the slot, or a dead-lettered batch left a
table out of step. Dropping the slot and starting over copies every table, holds a transaction
open for the whole copy and stops the stream meanwhile.

A copy taken while streaming meets the stream at no single point: a row read now may already be
older than a change the stream delivered a moment ago. Delivered after that change, the copy
would overwrite it with an older version, and a consumer that keeps the table would keep it.

## Decision

- **`POST /snapshot?table=schema.name`** on the admin API, with the admin token like pause and
  resume, starts a re-snapshot of one published table while the stream goes on
  (`CaptureEngine.snapshotTable`). It answers `202` once it started, `409` while another one runs
  or the engine is not streaming, `422` when the table cannot be copied this way, `503` when the
  database cannot be asked. Progress shows in `GET /status` under `tableSnapshot`. One at a time.
- **Chunks between two watermarks (DBLog).** The table is read in primary-key order, in chunks of
  1,024 rows: `WHERE (key) > (last key read) ORDER BY key LIMIT n`. Around each chunk, WalStream
  writes a low and a high watermark to the WAL with `pg_logical_emit_message(true,
  'walstream.snapshot', 'low:<window id>')` (and `high:`), the way heartbeats are written. Each is
  its own transaction, so it reaches the stream at a precise point among the other commits. The
  window id is random, so watermarks of another WalStream, or of an earlier run replayed after a
  restart, match no window and are ignored.
- **The stream decides what the chunk may still say.** While a window is open, the reading thread
  records the keys of the table that each streamed transaction changes (inserted, updated, with
  the old key of an update that changed it, or deleted), with the transaction's id. When the high
  watermark arrives, the chunk rows whose key was changed by a transaction the chunk's snapshot
  could not see are dropped, and the others are delivered right there, as `READ` events of the
  high watermark's transaction, before anything after it. A dropped row's newest state already
  went out in the stream; a kept row either was not changed in the window or holds every change
  the window saw, so the chunk holds its newest state at that point. Keeping a row whose change
  the chunk saw matters: an `UPDATE` that left a large (TOAST) value unchanged reaches the stream
  without it, and only the chunk's row has the whole row. A `TRUNCATE` of the table, or a change
  whose key is not known, that the chunk could not see drops the whole chunk; the rows the table
  has after a truncate were inserted after it, and stream on their own.
- **Commit order is not visibility order, so the window also looks back.** PostgreSQL writes a
  commit record before it makes the transaction visible. A transaction whose commit record comes
  just before the low watermark can still be invisible to the chunk's snapshot, so the window
  alone would not see its change and the chunk would keep the older row. The window is therefore
  registered before the low watermark is written, and the transactions streamed before the low
  watermark count the same way as those after it. The chunk is read in a `REPEATABLE READ`
  transaction whose snapshot (`pg_current_snapshot()`) comes with the rows, and at the high
  watermark the keys of every recorded transaction that the snapshot could not see are dropped. The low watermark's own statement returns its snapshot
  too: whatever it saw, the chunk's later snapshot sees, so the window forgets those transactions
  already then, and keeps nothing of a transaction it can tell the chunk will see. A stream that
  lags behind therefore does not fill the memory while the chunk waits for its lock.
- **Events.** A chunk row is a `READ` event (`op: "r"`, `source.snapshot: true`, `xid` 0, like
  the initial snapshot) with id `<high watermark's commit LSN>:<n>`, commit position and time of
  the high watermark. The high watermark's transaction changes nothing else, so the ids cannot
  clash, and they sort among the streamed ids exactly where the rows were delivered. The batch
  ends at the high watermark's end LSN, so the slot is confirmed past it only once every sink has
  the chunk: at-least-once is the rule of ADR-0004, unchanged.
- **Order per row (ADR-0005).** The chunk is handed to the sinks like one transaction, at its
  place in the stream: everything streamed before the high watermark, then the chunk, then what
  follows. `READ` events are partitioned by key like any other change, so each row keeps its
  order in every partition.
- **Read like the initial snapshot.** The connection sets `row_security` off and `search_path` to
  `pg_catalog` before its first query (so the catalog queries that check the table are covered
  too, CVE-2018-1058), and its queries time out after a minute. Each chunk takes
  `ACCESS SHARE` on the table (waiting at most 10 s), reads the catalog in the same snapshot and
  every value as text, through the same `TypeConverter`. The key's values go back in as parameters
  of unspecified type, parsed by the column's type.
- **What can be copied.** PostgreSQL 14 or later (older servers do not stream logical messages),
  a table the publication publishes without a row filter, a primary key whose columns the
  publication sends and whose operator classes are in `pg_catalog`, and replica identity
  `DEFAULT` or `FULL` on the table and each of its partitions, so that deletes carry the key.
  Anything else is refused before the first watermark. An operator class from elsewhere (an
  extension's `citext`, say) would make `(key) > (...)`, resolved in `pg_catalog`, compare in
  another order than the index, and skip rows.
- **Finished means delivered.** The snapshot is `FINISHED` once every sink delivered the high
  watermark of its last chunk, not when the stream reached it: the chunk's rows exist only in
  memory until then, and a restart before it replays the high watermark without its window.
- **Failures stay with the snapshot.** A failed chunk read (a lock timeout, a dropped table, a
  lost connection) marks the snapshot `FAILED` with its reason and leaves the stream alone. A stop
  marks it `STOPPED`. Neither is resumed: request it again.

## Alternatives considered

- **Watermarks in a signal table** (DBLog, Debezium). Needs write access to the source database
  and a table to maintain; `pg_logical_emit_message` needs only the `REPLICATION` attribute
  WalStream streams with, and leaves no rows behind.
- **One transaction for the whole table**, like the initial snapshot but without the export. It
  keeps a transaction open for the whole copy, holding back vacuum, and needs the stream paused
  or a merge with no bound on memory.
- **Keep only the window between the watermarks.** Simpler, and what DBLog describes, but it
  trusts that a transaction is visible as soon as its commit record is written. Under contention
  or synchronous replication it can lag behind, and the chunk would then deliver an older row
  after its newer change.
- **Wait until no transaction is committing before reading.** Detecting one is not possible
  from SQL without false positives (a transaction that committed a microsecond after the
  snapshot looks the same), and on a busy server the wait could last forever.
- **Remember progress across restarts**, in the watermarks or a table, to resume a stopped
  snapshot from its last chunk. Kept for later: a re-snapshot is cheap to request again, and
  rows already delivered are only repeated.

## Consequences

- Consumers receive every row of the table as `READ` events, interleaved with the stream. A row
  already in their copy arrives again; they apply `READ` events as upserts by key.
- Rows deleted while the snapshot runs and never re-read leave no trace, and rows inserted after
  their chunk was read come through the stream: the result, replayed in order, equals the table.
  `IncrementalSnapshotIT` checks that under concurrent inserts, updates and deletes.
- Two watermark transactions per chunk go through every logical decoding consumer of the
  database that asks for messages, with the prefix `walstream.snapshot`.
- The keys of the table changed while a window is open are held in memory; a window lasts one
  chunk read.
- A transaction whose commit had already been streamed to WalStream before the window was
  registered, and that is still invisible after the low watermark was written and the chunk read,
  is not looked back on. That needs a backend stalled between writing its commit record and
  leaving the process array for longer than the stream, two round trips and a query take: not
  observed, and not ruled out.
- A table whose primary key is ordered by an operator class outside `pg_catalog` (an extension's
  `citext`, say) cannot be snapshotted this way; the request is refused.
- A stop or a restart before `FINISHED` leaves the rows of the chunks not yet delivered out; the
  status says so, and the snapshot is requested again.
- A change of the table's columns between chunks is followed: each chunk is described on its own.
  A change of its primary key fails the snapshot.

## Updates

- The route is now `POST /snapshots?table=` (ADR-0013). Row filters are honored (the chunk query
  adds the publication's filter), and a key whose operator class an extension installed
  (`citext`) is compared and ordered by that class's own btree operators, written
  schema-qualified; a class that is neither in `pg_catalog` nor an extension's is still refused.
  Both sides of every such comparison, and the `ORDER BY` column, are cast to the class's input
  type, schema-qualified: the operator then resolves by an exact match of both argument types in
  its schema, which only the class's own operator has, so one of the same name that the schema's
  owner (or, before PostgreSQL 15, anyone in `public`) adds for a domain or another type is never
  chosen. A column whose class is in `pg_catalog` gets no cast: only a superuser adds operators
  there, and its input type may be a pseudotype (`anyenum`, `anyarray`) no value can be cast to.
  An extension's class on a pseudotype is refused.
- A key compared column by column is read with one query per key prefix, deepest first
  (`k0 = v0 AND k1 > v1`, then `k0 > v0`), in the chunk's transaction until the chunk is full. A
  single query with an `OR` of those branches could only start its index scan at `k0 = v0`, and
  would read again every row of that value already read, so a large `k0` group cost quadratic time.
- The window is seeded with the last transactions streamed before it opens (64 of up to 1,024
  events each), so a change that committed just before the low watermark, still invisible to the
  chunk, drops its row too.
