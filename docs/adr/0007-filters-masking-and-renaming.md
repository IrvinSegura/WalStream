# ADR-0007: Filters, masking and renaming in one step before the sinks

- Status: Accepted
- Date: 2026-11-25

## Context

Not every column should leave the database: notes meant for staff, emails and phone numbers of
customers, internal identifiers. Consumers also prefer their own names for tables and columns.
These rules must apply the same way to snapshot rows and streamed changes, and before any sink,
dead letter queue or log sees the values.

## Decision

- **One `EventTransformer`, applied by the engine** to every batch, snapshot or streamed, right
  before it is offered to the dispatcher. Sinks, partitions and dead letter queues only ever see
  transformed events. Rules name tables and columns as they are in PostgreSQL and run in a fixed
  order: excluded tables, excluded columns, masked columns, renamed columns and tables.
- **Excluded tables** drop their events, but the transaction still goes through (maybe empty), so
  the position keeps moving. **Excluded columns** disappear from `key`, `before`, `after` and
  `unchangedToast`. Removing a key column only makes more rows share a key, so per-row order is
  kept (the partition of a row is still deterministic).
- **Masking replaces values wherever they appear, the key included**, and keeps SQL `NULL` as
  `NULL`:
  - `hmac-sha256` (CLI: `hash`): the hex HMAC-SHA256 of the value's text under a secret key of at
    least 16 bytes, read from an environment variable. Equal values give equal results, so masked
    columns can still be joined, compared and used as keys.
  - `redact`: `NULL`.
- **Renaming** changes `source.table` and column names. A rename that would clash with another
  column of the row fails the event (and stops the stream) rather than silently dropping a value.
- **Rules that contradict each other are refused when built**: an excluded table or column with
  other rules, two tables or two columns renamed to the same name, a column masked two ways.
- **Rules fail closed.** A rule on a table the publication does not publish stops WalStream at
  start, and a column rule naming a column that a table's rows do not have fails the event: a
  misspelled name, or a column renamed since, would otherwise let the real column through
  unmasked. Names are compared exactly, as PostgreSQL spells them.
- **Event ids never change.** A dropped event leaves a gap in its transaction's numbering, which
  consumers do not rely on.
- The rules come from repeatable `watch` options (`--exclude-table`, `--exclude-columns`,
  `--mask`, `--rename-table`, `--rename-column`) or from the `pipeline` section of the YAML
  configuration of `walstream run` (ADR-0008); both build the same `EventTransformer`.

## Alternatives considered

- **Plain SHA-256**, as first sketched in the design document. Emails and phone numbers are
  few enough to hash them all and look the results up, so an unkeyed hash hides little. A keyed
  HMAC keeps the useful property (equal in, equal out) without that weakness.
- **Filtering in the publication** (column lists and row filters, PostgreSQL 15+). Better when
  available: the data never leaves the server. WalStream honors column lists, but cannot rely on
  them for older servers or for masking and renaming.
- **Transform in each sink.** Every sink would reimplement it, and the dead letter queue would
  keep untransformed values.
- **Excluding key columns refused.** Safer for consumers that dedupe by key, but with
  `REPLICA IDENTITY FULL` every column is a key column, which would forbid excluding anything.

## Consequences

- Masked values change type: a hashed integer becomes a string; redacted values are `NULL` and
  cannot be told from a real `NULL`.
- Changing the masking key changes every masked value: consumers that use them as keys see new
  rows.
- Masking a column whose key changes still hashes the old and new values consistently, so a
  key change of a masked key is still detected as one.
- The transformer is applied on the streaming thread; masking costs one HMAC per masked value, on
  a copy of a `Mac` initialized once.
- A publication that leaves a column out (a column list) and a rule on that column conflict: the
  rule has to go. A partitioned table published without `publish_via_partition_root` sends its
  partitions' names, which the rules have to name.
