# ADR-0001: Read `pgoutput` with pgjdbc's replication API and decode it by hand

- Status: Accepted
- Date: 2026-11-24

## Context

WalStream reads changes from PostgreSQL's logical replication. Two choices shape everything
after it:

1. **Which output plugin turns WAL records into messages.** `pgoutput` is built into PostgreSQL
   10+ and is what native logical replication uses. `wal2json` and `decoderbufs` are extensions
   that produce JSON or protobuf, but they must be installed on the server, which managed
   services do not always allow.
2. **Who speaks the replication protocol.** The streaming replication protocol (`START_REPLICATION`,
   `CopyBoth`, `XLogData`, keepalives and standby status updates) can be implemented on a raw
   socket, or used through pgjdbc's replication API.

## Decision

- Use **`pgoutput`, protocol version 1**, and **decode its binary messages by hand** in a pure
  module with no I/O (`walstream-pgoutput`, ADR-0002).
- In this first phase, let **pgjdbc's replication API** open the connection, start the stream,
  answer keepalives and send status updates. WalStream reads each `XLogData` payload as raw
  bytes (`ReplicationSource`) and never asks pgjdbc to interpret it.

## Alternatives considered

- **`wal2json`.** Readable JSON with no decoder to write, but it needs an extension on the
  server, its JSON loses type detail (everything is text or a JSON number), and it hides the
  protocol this project exists to understand.
- **Implementing the replication protocol on sockets now.** The deepest option, but it would
  delay the first visible result by weeks (authentication with SCRAM, `CopyBoth` framing). It
  stays as an optional later phase; `ReplicationSource` is the only class that would change.
- **Debezium embedded.** Production-ready, but then WalStream would be a wrapper around it.

## Consequences

- Works on any PostgreSQL 13+ with `wal_level = logical`, including managed services, with no
  extension. PostgreSQL 13 is the floor because WalStream reads `wal_status` and relies on
  `max_slot_wal_keep_size`, both added in 13; `pgoutput` itself exists since 10.
- The decoder is plain Java over byte arrays, so it can be tested with captured bytes
  (golden files) and property tests without a database.
- WalStream depends on pgjdbc's replication API for keepalives and status updates; its
  behavior (non-blocking `readPending`, status interval) must be covered by integration tests.
- Protocol 1 does not stream large in-progress transactions (protocol 2+, PostgreSQL 14+): a big
  transaction arrives only after it commits. Moving to protocol 2 is an optional later phase.

## Updates

- Protocol 2 is decoded too, as an opt-in (`source.streamInProgress`, PostgreSQL 14+): the stream
  messages `S E c A` and the subtransaction xid that changes carry inside a block. The decoder now
  tracks whether a block is open, so one instance follows one stream. Streamed transactions are
  still delivered whole on their commit; see [the protocol notes](../pgoutput-protocol.md).
  `StreamingTransactionsIT` forces streaming with a 64 kB `logical_decoding_work_mem`.
