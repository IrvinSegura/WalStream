# ADR-0003: Change events grouped by transaction, with deterministic ids and typed values

- Status: Accepted
- Date: 2026-11-24

## Context

The decoder (ADR-0002) ends with typed `pgoutput` messages. Sinks need something else: one self-describing
event per changed row, with named and typed columns, grouped so that a transaction is delivered
whole. Four questions shape that envelope:

1. **Identity.** Delivery is at-least-once (the slot replays everything after the last confirmed
   position), so a consumer must be able to recognize a duplicate.
2. **Grouping.** Confirming a position to PostgreSQL only makes sense at a transaction boundary,
   and consumers that keep a copy of the data should not see half a transaction.
3. **Schemas.** Rows arrive as positional tuples; the column names and types come from
   `Relation` messages, which can change in the middle of the stream, even in the middle of a
   transaction.
4. **Types.** Every value arrives as PostgreSQL text. JSON consumers want numbers, booleans and
   embedded documents, but some types (such as `numeric`) do not fit a JSON number without loss.

## Decision

- **Event id = `<commit LSN>:<index>`** (`EventId`), the index counting the transaction's changes
  from 0. The commit LSN is the same on every replay of a transaction, so the id is
  deterministic, unique and ordered in commit order. The event also carries `xid` and the commit
  time in its `source`.
- **`TransactionAssembler` holds a transaction's events until its `Commit`** and returns them as
  one `TransactionBatch` (`xid`, `commitLsn`, `endLsn`, `commitTime`, events). `endLsn` is what
  ADR-0004 confirms once every sink has the batch. A `Begin` inside a transaction, a change
  outside one or a `Commit` that does not match its `Begin` stops the stream, like a protocol
  error in ADR-0002. Transactions with no change to a published table still produce a (empty)
  batch, so their position can be confirmed later; `StdoutSink` prints nothing for them.
- **Each change is converted when it arrives**, with the table's schema at that moment, so a
  `Relation` sent in the middle of a transaction (`ALTER TABLE` and then more writes) applies to
  the changes after it and not to the ones before.
- **`SchemaRegistry` versions each table's schema**: version 1 for the first `Relation` of a
  table, plus one each time its columns (names, type OIDs, type modifiers, key flags) differ from
  the previous one. A repeated identical `Relation` (sent at the start of every streaming session)
  keeps the version. Versions are counted per table name, so a table dropped and created again
  continues its versions under a new OID. Every event carries its `schemaVersion`.
- **The envelope** (`ChangeEvent`) follows the original design document's event model: `id`, `op`
  (`c u d t r`), `source` (database, schema, table, commit LSN, xid, commit time, snapshot flag),
  `key`, `before`, `after`, `unchangedToast` and `schemaVersion`.
  - `before` and `after` are `Optional<Row>`, never an empty row: an update has no `before` unless
    PostgreSQL sent the old row (ADR-0002). An old row of kind `K` keeps only the key columns.
  - `key` holds the replica identity columns (the `Relation` key flags), taken from `after`, or
    from `before` for a delete and for a key column whose large value was not sent in `after`.
  - Large unchanged values are listed by name (`unchangedToast`, and `beforeUnchangedToast` for a
    `FULL` old row) and never written as `null`.
  - A `TRUNCATE` of several tables gives one `t` event per table, with no rows and no key.
  - `Type`, `Origin` and logical messages produce no event.
- **`TypeConverter` maps text to a sealed `ColumnValue`** by type OID: `bool` to a boolean,
  `int2`/`int4`/`int8`/`oid` to an integer, finite `float4`/`float8` to a float (`NaN` and the
  infinities as text), `json`/`jsonb` to an embedded document, `bytea` to base64,
  `date`/`timestamp` to ISO-8601, `timestamptz` to ISO-8601 in UTC, and one-dimensional or
  multidimensional arrays of those to arrays. `numeric` stays text so no precision is lost; any
  other type (`text`, `uuid`, `interval`, enums, ...) stays as PostgreSQL wrote it, and so does an
  array of a type not in the list (`{happy,sad}` for an enum array), as one string. Text that does
  not match its type's format is an error, never a silent fallback to a string, and the error
  names the column and type but never the value.
- **`walstream-pipeline` is a new pure module** (no I/O, depends on `walstream-pgoutput`) with
  `TransactionAssembler`, `SchemaRegistry` and `TypeConverter`. The original design placed
  `TypeConverter` in `walstream-postgres`, but it only reads text and has nothing to do with a
  connection; next to the assembler it can be tested without pgjdbc or a database.
- **`walstream watch` prints events, not protocol messages.** `PgOutputJson` and its private
  `Relation` cache are gone; `ChangeEventJson` (in `walstream-sinks`) is the one JSON format that
  the file, webhook and Redis sinks (ADR-0005) reuse. `--limit` now counts transactions with
  changes for `watch` (and still messages for `dump`). `watch` writes UTF-8 whatever the console's
  code page.

## Alternatives considered

- **A random or sequence-based event id.** Unique, but a replayed change would get a new id and
  consumers could no longer drop duplicates.
- **`<LSN of the change>` as the id.** pgoutput does not send a reliable per-change position
  (every change of a transaction can carry the same `XLogData` start), so it would not be unique.
- **Emitting events as they arrive, without waiting for `Commit`.** Lower latency and no
  buffering, but protocol 1 only streams committed transactions anyway, and confirming positions
  needs transaction boundaries.
- **Schema versions as a hash of the columns.** Deterministic across restarts, but opaque; a
  counter matches the original design's model and is easy to read. Revisit if consumers start relying on
  versions across restarts.
- **Jackson's `JsonNode` as the value type.** It would tie `walstream-core` to Jackson; the
  sealed `ColumnValue` keeps core free of dependencies and lets a future JDBC sink map values
  without JSON.
- **Falling back to text when a value does not parse.** Keeps the stream alive, but a column
  would silently change its JSON type in the middle of the stream.

## Consequences

- A consumer can deduplicate by `id`, and the at-least-once guarantee of ADR-0004 is usable.
- A transaction's events are held in memory until its `Commit`: one that changes millions of
  rows needs memory for all of them. Splitting huge transactions into several batches (all but
  the last one not confirmable) belongs with the bounded queues and backpressure of ADR-0004.
- The commit's batch is converted to JSON and printed on the streaming thread, which sends no
  status update meanwhile: a transaction big enough to take longer than `wal_sender_timeout` to
  print gets the connection dropped. Handing batches to sink threads through bounded queues, while
  the reader keeps answering the server, is ADR-0004's backpressure work.
- Embedded `json`/`jsonb` documents are copied with Jackson's limits lifted (depth, number length,
  name length): PostgreSQL accepts documents beyond Jackson's defaults, and one that WalStream
  refused would stop the stream on every restart.
- Schema versions restart at 1 with the process, so after a restart the same change can come
  back with a different `schemaVersion` than it had the first time if the table changed while
  streaming. Persisting versions belongs with the offset store.
- With `REPLICA IDENTITY FULL`, PostgreSQL flags every column as key, so `key` is the whole row.
  Partitioning by key (ADR-0005) needs the real primary key for such tables, read from the catalog.
- `timestamptz` arrives in the session's time zone (the JVM's, as pgjdbc sends it) and is
  converted to UTC; `timestamp`, `date` and arrays rely on `DateStyle=ISO`, which pgjdbc always
  sets. `bytea` is read in both `hex` and `escape` output formats.
- Type names from `Type` messages are not used: enums and other custom types are text either
  way. Writing `int8` as a string for JavaScript consumers, which the original design mentions, waits for
  the configuration file.

## Updates

- `int8` as a JSON string: `pipeline.int8AsString` (`watch --int8-as-string`) writes `int8`
  values, and the elements of `int8` arrays, as strings, so a JavaScript consumer never rounds
  one above 2^53. Off by default; numbers otherwise. The JSON envelope's `db`, `lsn` and
  `commitTs` are now `database`, `commitLsn` and `commitTime` (ADR-0013).
