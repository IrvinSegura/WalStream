# ADR-0002: A strict decoder with an explicit model of what `pgoutput` leaves out

- Status: Accepted; amended by [ADR-0003](0003-change-events-and-transaction-batches.md)
- Date: 2026-11-24

## Context

`walstream-pgoutput` turns the bytes of each `pgoutput` message into a typed record. The
protocol has several places where a careless model loses or invents data:

- An `Update` carries the old row only sometimes: with `DEFAULT` or `USING INDEX` identity, only
  when a key column changed; never with `NOTHING`.
- An old row of kind `K` (key) lists **every** column, but the non-key ones are sent as `NULL`.
  They are not old values.
- A large (TOASTed) value that did not change is not sent at all (`u`). It is not `NULL`.
- OIDs and transaction ids are unsigned 32-bit numbers, which a Java `int` shows as negative
  once they pass 2^31.
- A wrong length or a misread field silently shifts everything after it.

## Decision

- **Model absence explicitly.** `Update.oldTuple()` is an `Optional<OldTuple>`; `OldTuple` keeps
  its kind (`KEY` or `FULL`); `TupleValue` is a sealed type with `NULL`, `UNCHANGED_TOAST`,
  `Text` and `Binary`, so code that consumes a row has to handle each case (`switch` is checked
  for exhaustiveness).
- **Hold OIDs and xids as `long`**, read as unsigned.
- **Be strict.** Every read checks what is left; every length is checked before anything is
  allocated; a message must be consumed exactly. Anything else throws `ProtocolException`, and
  the stream stops instead of skipping the message, because skipping would lose a change.
- **Keep the decoder stateless and without dependencies** other than `walstream-core`. It does
  not remember `Relation` messages or open transactions; the stages after it (ADR-0003) do.
- **Text values stay as PostgreSQL text** (`TupleValue.Text`). Converting them by type OID is
  `TypeConverter`'s job (ADR-0003), so the decoder never guesses a type. Text must be valid UTF-8:
  a `SQL_ASCII` database sends bytes unconverted, and replacing them with U+FFFD would change
  the row without telling anyone, so it is a `ProtocolException`.
- **Ask for logical messages** (`messages 'true'`) on PostgreSQL 14+, where the option exists, and
  decode `Origin` and `Type` too, so every message of protocol 1 is covered.
- **Test against real bytes.** Each message type has a golden file captured from PostgreSQL 18
  (`GoldenFileCapture`), plus hand-built messages for edge cases and every truncation of the
  real ones.

## Alternatives considered

- **A nullable old tuple and a `char` marker** (the original design's sketch). Shorter, but nothing stops
  a consumer from reading a missing `before` as an empty row.
- **Skipping or logging undecodable messages.** Keeps the stream alive, but turns a decoder bug
  into silent data loss, which is exactly what WalStream promises not to do.
- **Decoding text values to `byte[]`** and leaving UTF-8 to later. Slightly faster, but every
  consumer would decode them anyway; the JMH benchmark (ADR-0010) can revisit this.

## Consequences

- Consumers must handle `Optional.empty()` and `UNCHANGED_TOAST`; the JSON output lists the
  latter as `unchangedToast` instead of printing `null`, and leaves the non-key `NULL`s of a `K`
  tuple out.
- A protocol mismatch stops WalStream with the offending message's position and a hex dump,
  which is easy to turn into a new golden file and test.
- Recapturing the golden files changes their LSNs, OIDs and timestamps, so the golden tests must
  be updated with them.
- `StdoutSink` and its `PgOutputJson` were a protocol-level view at first, with their own
  `Relation` cache. Since ADR-0003 the sink takes `ChangeEvent`s, which carry the schema from
  `SchemaRegistry`; `PgOutputJson` and its cache are gone.
- Logical messages are not filtered by the publication: any session that may call
  `pg_logical_emit_message` can put a message in the stream, and so can any write of a huge row.
  Nothing caps the size of one message, so a very large one can exhaust the heap, and since
  nothing is confirmed it comes back on restart. This is still open (the queues bound
  transactions, not bytes): grant `EXECUTE` on that function only to roles that need it, and size
  the heap for the largest transaction.
