# Notes on the `pgoutput` binary format (protocols 1 and 2)

How `PgOutputDecoder` reads each message. The source of truth is PostgreSQL's "Logical
Replication Message Formats"; the bytes below are real, from the golden files in
[walstream-pgoutput/src/test/resources/golden](../walstream-pgoutput/src/test/resources/golden).

Every integer is big-endian and signed on the wire; OIDs and xids are read as unsigned.
Strings (`String`) end with a `NUL` byte and arrive in UTF-8, the client encoding pgjdbc sets.
Timestamps (`Int64`) count microseconds from `2000-01-01T00:00:00Z`.

## Messages

| Type | Fields after the type byte |
|---|---|
| `B` Begin | Int64 final LSN · Int64 commit time · Int32 xid |
| `C` Commit | Int8 flags (0) · Int64 commit LSN · Int64 end LSN · Int64 commit time |
| `O` Origin | Int64 origin commit LSN · String origin name |
| `R` Relation | Int32 OID · String namespace (empty for `pg_catalog`) · String name · Int8 replica identity (`d n f i`) · Int16 column count · per column: Int8 flags (1 = key) · String name · Int32 type OID · Int32 type modifier |
| `Y` Type | Int32 OID · String namespace · String name |
| `I` Insert | Int32 relation OID · `N` · TupleData |
| `U` Update | Int32 relation OID · optional (`K` or `O` · TupleData) · `N` · TupleData |
| `D` Delete | Int32 relation OID · `K` or `O` · TupleData |
| `T` Truncate | Int32 relation count · Int8 options (1 = `CASCADE`, 2 = `RESTART IDENTITY`) · Int32 OID per relation |
| `M` Message | Int8 flags (1 = transactional) · Int64 LSN · String prefix · Int32 length · bytes |

### Protocol 2: transactions streamed while in progress

With `proto_version '2'` and `streaming 'on'` (PostgreSQL 14+, `source.streamInProgress`), the
server sends a transaction that outgrows its `logical_decoding_work_mem` in blocks while it is
still open, instead of spilling it to its own disk and sending it after the commit. Other
transactions commit, and arrive whole, between two blocks of it.

| Type | Fields after the type byte |
|---|---|
| `S` Stream Start | Int32 xid · Int8 first segment (1 for the transaction's first block) |
| `E` Stream Stop | nothing |
| `c` Stream Commit | Int32 xid · Int8 flags (0) · Int64 commit LSN · Int64 end LSN · Int64 commit time |
| `A` Stream Abort | Int32 xid · Int32 subtransaction xid (equal to xid when the whole transaction aborted) |

Between `S` and `E`, every `R Y I U D T M` carries an Int32 xid right after its type byte: the
subtransaction that made the change, which a later `A` with that subtransaction xid drops (a
`ROLLBACK TO SAVEPOINT`). Outside a block they have no xid, as in protocol 1, so the decoder
tracks whether a block is open. `TransactionAssembler` keeps each streamed transaction's changes
until its `c`, which gives the batch its commit LSN, or its `A`, which forgets them; nothing of it
reaches a sink before the commit.

`TupleData` is an Int16 column count and, per column, one kind byte:

| Kind | Meaning | Followed by |
|---|---|---|
| `n` | `NULL` | nothing |
| `u` | unchanged TOASTed value, not sent | nothing |
| `t` | text format | Int32 length · bytes |
| `b` | binary format (protocol 2+ with `binary`) | Int32 length · bytes |

## Reading an `Update` that changed the key

`UPDATE golden_items SET id = 2 WHERE id = 1` on a table `(id int PRIMARY KEY, name text, note text)`:

```text
55                 U   Update
00 00 40 07            relation OID 16391
4b                 K   old tuple: the replica identity only
00 03                  3 columns
74 00 00 00 01 31  t   "1"           <- the old key
6e                 n   NULL          <- name: not sent, NOT an old NULL
6e                 n   NULL          <- note: not sent
4e                 N   new tuple
00 03                  3 columns
74 00 00 00 01 32  t   "2"
74 00 00 00 13 ... t   "mechanical keyboard" (19 bytes)
74 00 00 00 0f ... t   "ünïcödé ✓" (15 bytes of UTF-8)
```

Without a key change the same `UPDATE` has no `K` part: it goes straight to `N`. With
`REPLICA IDENTITY FULL` the marker is `O` and every old column carries its value.

## Things that are easy to get wrong

- `Relation` messages have WAL position `0/0` and are sent once per streaming session (and again
  after `ALTER TABLE`), not once per transaction. A consumer that starts mid-stream still gets
  them, because the cache is per session.
- `K` tuples list all columns, with the non-key ones as `n`. Showing those as old values would be
  wrong; the JSON output leaves them out.
- `u` means "kept its value". The JSON output lists those columns under `unchangedToast`.
- A non-transactional `M` arrives outside any `Begin`/`Commit`, as soon as it is decoded, even
  if its transaction later rolls back. Logical messages are only sent when the stream asks for
  `messages 'true'` (PostgreSQL 14+).
- The `B` final LSN equals the `C` commit LSN; the `C` end LSN is what is confirmed back to the
  server once the transaction is delivered.
