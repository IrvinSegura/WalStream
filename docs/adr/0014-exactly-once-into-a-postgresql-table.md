# ADR-0014: Exactly once into a PostgreSQL table

- Status: Accepted
- Date: 2026-11-30

## Context

Every sink so far is at least once (ADR-0004): a crash replays what some sink delivered but the
slot had not yet confirmed, and the consumer drops the repeats by `id`. A sink whose destination
can take part in a transaction can do better. It can write the events and how far it got in the
same transaction, and then a replay finds that offset and skips what the destination already
holds. The original design listed such a JDBC sink, with a store of offsets it called `OffsetStore`, as
an optional phase.

The slot still confirms only what every sink delivered, and the engine still replays from there.
Exactly once therefore comes from the destination, not from the source.

## Decision

- **A sink of its own, `JdbcSink`, in its own module** (`walstream-sinks-jdbc`), like every
  destination with dependencies of its own. Configured as `type: jdbc`.
- **Two tables, created if missing** in a schema that must exist (`eventsTable`, by default
  `public.walstream_events`, and `offsetsTable`, by default `public.walstream_offsets`). The
  events table gets one row per event: the sink's name, the event's commit LSN and index (the
  primary key, with the sink), the operation, the table, the commit time, and the whole event in
  the format every sink writes. The offsets table gets one row per sink: the id of the last event
  the destination holds. Several sinks can share both tables, each with its own rows.
- **The event column is `json`, not `jsonb`.** A source `json` value may hold what `jsonb`
  rejects (an escaped NUL character, a number beyond `numeric`). With `jsonb`, anyone who can
  write such a value to a published column would stop the sink on every run.
- **One destination transaction per delivery.** It locks the sink's offsets row
  (`SELECT ... FOR UPDATE`, creating it first if missing), inserts the events after that offset,
  moves the offset to the last one, and commits. If everything was already there, it rolls back
  and counts as delivered. A group (ADR-0012) is one transaction too. The inserts go in JDBC
  batches (`reWriteBatchedInserts`) of at most `JdbcSink.MAX_ROWS_PER_JDBC_BATCH` rows, so a
  transaction of millions of rows does not hold all its statements in the driver at once; it
  still commits once.
- **Skipping by offset needs commit order.** Event ids grow with commit order, also for both
  kinds of snapshot, so "after the offset" means "not yet held". With partitions, a later event
  could arrive before an earlier one, which would then be skipped. The configuration therefore
  allows a `jdbc` sink one partition only, and no `maxBatchSize`, so that each source transaction
  is one destination transaction. An event that still arrives at or before one seen earlier in
  the same delivery stops the stream (a fatal failure) rather than be skipped.
- **The lock makes a second instance wait its turn.** Two WalStream instances writing as the same
  sink (a failover, or an old process not quite dead) serialize on the row lock. Under read
  committed, the one that waited reads the offset the other committed and skips what it wrote.
- **Timeouts on the server.** Each connection sets `lock_timeout` and `statement_timeout` to the
  sink's `timeout`, and the socket timeout is longer by `JdbcSink.SOCKET_TIMEOUT_MARGIN_SECONDS`. A lock held too long, or a slow
  statement, fails cleanly on a connection that stays usable, instead of the socket being cut and
  the backend left queued on the lock.
- **Only the batch's own errors are dead-lettered.** Dead-lettering a batch lets the next delivery
  move the offset past it, so the destination never gets it. Errors are therefore sorted by
  SQLState:
  - a lost connection (classes `08`, `57P`) or a destination that became a standby (`25006`)
    closes the connection and is retried on a new one;
  - a serialization failure or deadlock (`40`), insufficient resources (`53`), or a lock or
    statement timeout (`55P03`, `57014`) is retried on the same connection;
  - a data or constraint error (`22`, `23`), or an event whose `json` value is not valid JSON, is
    the batch's own: it goes to the dead letter queue if there is one;
  - anything else (a dropped table, a revoked privilege, failed authentication) is fatal: it
    stops the stream until someone fixes the destination, instead of dead-lettering every batch.
- **Retries by default.** Without a `retry` block, a `jdbc` sink retries as
  `ConfigLoader.JDBC_SINK_RETRY` says (10 attempts, from 1 s up to 1 min apart), so a network
  blip does not dead-letter a batch.
- **No row data in errors.** pgjdbc's `logServerErrorDetail` is turned off, since a failed batch
  insert otherwise quotes its parameters (whole events) in the message that reaches logs and the
  dead letter queue. A URL that sets it is refused, as URL parameters win over the sink's own.
- **The same transport rules as the source.** No password in the URL (it would reach error
  messages): `passwordEnv` names an environment variable. A non-local host without
  `sslmode=verify-full`, or with an `sslfactory` or `sslhostnameverifier` that skips pgjdbc's
  checks, is warned about, and refused with `requireTls: true`. Both URLs go through one class,
  `PostgresUrl` in `walstream-postgres`, so the source's rules and the sink's cannot drift apart,
  and the mode is read as pgjdbc reads it (`ssl=true` alone means `verify-full`). The sink module
  depends on `walstream-postgres` for it: no new library, but the replication classes come along
  on its classpath, unused. Table names are always quoted.
- **Only the primary key is indexed.** It already serves the main read, a sink's events in commit
  order. Other indexes are left to the operator, with their measured cost (see Consequences).

## Alternatives considered

- **Keeping the offset in the source** (the slot, or a table next to it). The destination would
  still need a transaction of its own, and nothing could tie the two commits together without
  two-phase commit, which needs `max_prepared_transactions` and leaves prepared transactions
  behind after a crash.
- **`INSERT ... ON CONFLICT DO NOTHING` without offsets.** It is idempotent too, but every
  replayed event costs a round trip and an index lookup, and nothing serializes two instances: both
  would write, interleaved. An offset also tells an operator how far the destination got.
- **Applying the changes to replica tables** (upserts and deletes by key, as a replica would).
  It needs the schema of every table, DDL handling and type mapping, which is a much larger
  project. The events table holds what is needed to build one later, in SQL, in commit order.
- **`jsonb` for the event column.** Better to query, but see above: one value could stop the
  sink. A view or a generated column can cast to `jsonb` where the data allows it.
- **A copy of the URL and TLS checks in each module.** They are a few lines, but they are a
  security rule (what counts as a verified server), and a copy hardened in one place would leave
  the other weak with no test noticing.
- **Indexes by table and by time, created with the tables.** Every insert would pay for them,
  including for operators who never query that way.
- **A Kafka sink with transactions.** It brings a broker into the demo and the tests; left for
  later.

## Consequences

- With a `jdbc` sink, each change appears once in the destination even across crashes, retries
  and restarts. The slot is still confirmed at least once, so other sinks still see repeats.
- The sink delivers in commit order on one partition and one connection, so its throughput is
  bounded by one connection's round trips. Group commit amortizes them when it falls behind.
- A dead-lettered batch is not in the destination; the offset moves past it with the next
  delivery, as it would for any sink.
- The user needs `CREATE` on the schemas, or the tables created beforehand with the definitions
  in `JdbcSink`'s documentation, plus `SELECT`, `INSERT` and `UPDATE` on them.
- The only index is the primary key, which already serves a sink's events in commit order. Other
  reads need indexes of their own, which every insert pays for. Measured with
  `walstream-benchmarks/sql/jdbc-sink-index-cost.sql`: 200,000 events of about 400 bytes from 20
  source tables and one sink, in transactions of 1,000 rows, into PostgreSQL 18 in Docker on a
  laptop (`shared_buffers` 128 MB), six runs per case after one to warm up:

  | Extra index | Median | Range | Against the primary key alone |
  |---|---|---|---|
  | None (primary key only) | 1.36 s | 1.21–1.59 s | — |
  | Partial, one table: `(commit_lsn, event_index) WHERE sink = … AND table_name = …` | 1.21 s | 1.08–1.59 s | none measurable |
  | B-tree by time: `(committed_at)` | 1.53 s | 1.21–2.67 s | about +12 % |
  | BRIN by time: `USING brin (committed_at)` | 2.31 s | 2.17–2.79 s | not cheaper here |
  | Every table: `(sink, table_name, commit_lsn, event_index)` | 3.37 s | 3.29–3.42 s | about +147 % |

  The laptop was noisy: in two earlier runs of the same cases, the index by every table cost
  +37 % and +130 %, and the one by time +9 %. Only two results held every time: a partial index
  per table costs nothing measurable, and an index by every table costs far more. That index
  inserts at a different place in the tree for each source table, and is more than twice the size
  of the primary key (23 MB against 9.7 MB here); on a table larger than memory it costs more
  still. BRIN, cheap in size, was not cheaper to maintain at this scale, and only helps ranges.
  The README therefore suggests a partial index per table to read one table in order, and a
  B-tree by time where it is worth about a tenth more per insert.
- Such indexes must be built with `CREATE INDEX CONCURRENTLY`. A plain `CREATE INDEX` blocks
  inserts while it builds, and if that outlasts the sink's retries, a batch goes to the dead letter
  queue and the destination never gets it.
- The destination's offset belongs to one source. Pointing the same sink name at another
  database, whose LSNs may be lower, would skip its events: use a new sink name, or delete the
  sink's rows from both tables first.
- An interrupted initial snapshot is taken again under a new consistent point, so its rows get
  new ids and the destination holds both copies, as any consumer would (ADR-0006).

## How it is tested

`PostgresUrlTest` covers the URL and TLS rules that both share. `JdbcSinkTest` covers what else
needs no database: table names, `logServerErrorDetail`, and how each SQLState is sorted.
`JdbcSinkIT` runs against a real PostgreSQL:

- a run that confirms nothing, followed by one that replays all of it, with each event inserted
  once and in commit order;
- deliveries that overlap what the destination holds;
- events out of order, which are fatal and insert nothing of the group;
- two sinks sharing the tables;
- `json` values that `jsonb` would reject;
- a check constraint that rejects a batch, which is not retried, with no row data in the error;
- a dropped table, which is fatal;
- a lock held past the timeout, which is retryable on the same connection;
- a connection the server terminates, which is retried on a new one;
- two instances writing as the same sink, each round started at the same moment: one pair
  delivering the same transactions, another delivering groups of different sizes, so the one
  behind often finds part of its group written. Either way the destination holds exactly the
  events sent, once each, and the offset of the last one.
