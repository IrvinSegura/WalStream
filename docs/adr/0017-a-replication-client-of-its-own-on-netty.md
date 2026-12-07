# ADR-0017: A replication client of its own, on Netty

- Status: Accepted
- Date: 2026-12-03

## Context

WalStream decodes pgoutput by hand (ADR-0001), but until now it received the bytes through
pgjdbc's replication API: pgjdbc opened the connection, authenticated, sent `START_REPLICATION`,
framed the copy and answered the server's keepalives. The original design's last optional phase was to
speak that part of the protocol too: the startup message, SCRAM-SHA-256, `IDENTIFY_SYSTEM`,
`START_REPLICATION`, the copy in both directions, and its `XLogData`, primary keepalive and
standby status update messages.

The point is to own and show the whole path from the socket to the event. It is not to replace
pgjdbc: pgjdbc is mature, and WalStream needs it anyway for ordinary queries.

## Decision

- **A module of its own, `walstream-pgwire`, on Netty**, with no dependency on the rest of
  WalStream: `ReplicationConnection` and what it needs (`FrontendMessages` writes messages,
  `FrameDecoder` cuts them and `Inbox` queues them, `TlsNegotiator`, `Authenticator`,
  `ScramSha256`, `Md5Password`). `walstream-postgres` wraps it as one of two
  `ReplicationStream`s behind `ReplicationSource`; the other wraps pgjdbc's API. The source
  config chooses with `replicationClient: pgjdbc | native`, and `watch` and `dump` with
  `--replication-client`. **The default stays `pgjdbc`.**
- **Only the replication stream changes.** Slots, publications, snapshots (including
  `CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT`), heartbeats, the liveness query and the leader
  lock still go through pgjdbc, with either client.
- **One reader thread, one event loop thread.** Each connection has its own Netty event loop of
  one daemon thread. The event loop only frames messages (a type byte, then a length that
  counts itself) and copies them: an `XLogData` becomes an object with its payload copied once,
  everything else is queued as raw bytes. Every decision is made by the thread that reads,
  through the same non-blocking `readPending()` pgjdbc offers, so `ReplicationSource` treats both
  clients alike. That thread answers a keepalive that asks for a reply as it reads it, and, as
  pgjdbc does, sends a status update by itself every 10 seconds while it reads: behind a large
  transaction that nothing can confirm yet and a slow sink, the server's keepalive may wait in
  the queue longer than the server waits for an answer. Between empty reads, `ReplicationSource`
  pauses (1 ms, then 10 ms once the stream is quiet) so an idle stream does not spin a core;
  through `awaitMessage`, the native client ends the pause the moment a message arrives, where
  pgjdbc's sleeps it out. `abort()` is the one call any thread may make: it closes the socket.
- **Flow control through TCP.** Past 16 MiB of unread messages, the channel stops reading the
  socket (`autoRead` off), and reads again below 4 MiB. Each message counts its bytes plus 64,
  about what holding it costs besides, so a flood of empty messages pauses reading too. After
  pausing, the event loop checks the count again: the reader may have drained the queue in
  between, and seen nothing to resume. A slow reader holds the server back rather than filling
  the heap; pgjdbc reads from a blocking socket and gets the same for free. A message may be up
  to PostgreSQL's 1 GiB, as with pgjdbc, but only once the server is ready for queries: before
  that, 1 MiB, so a peer that has not authenticated cannot make the client buffer a gigabyte.
  A large message gets room in steps that at least double, rather than Netty's default 4 MiB
  steps, which would copy it over and over as it arrives. The automatic status updates are
  skipped while the server is not reading what the client sends, so a server that asks for
  answers it never reads cannot fill the client's memory either.
- **The JDBC URL is the one configuration.** `NativeConnectionSettings` reads the source's URL
  with pgjdbc's own parser and defaults: hosts and ports, database, `sslmode`, `sslrootcert`
  (the same default file pgjdbc uses, needed only by the modes that check the server),
  `connectTimeout`. Several hosts are tried in turn, as pgjdbc does: one that cannot be reached
  or that refuses (shutting down in a failover, a wrong password) is skipped, and the last
  failure is reported with the others attached.
- **Settings it cannot honor are refused, not ignored.** Client certificates (`sslcert`,
  `sslkey`, `sslpassword`), a custom `sslfactory` or `sslhostnameverifier`, authentication
  plugins, GSS encryption, `sslNegotiation=direct`, `channelBinding=require` and a
  `targetServerType` other than `any` stop the configuration from loading, naming the setting
  and the way out (`replicationClient: pgjdbc`). Ignoring them would connect less safely, or to
  another server, than the URL says. Unlike pgjdbc, the client does not pick up a default client
  certificate (`postgresql.crt`) on its own. `sslmode=allow` is read as `prefer`: both accept
  either, unchecked, and a replication connection gains nothing from trying without TLS first.
- **TLS as libpq does it.** `SSLRequest`, then a one-byte answer: `S` starts TLS, `N` goes on in
  the clear unless the mode requires TLS. Any byte the server sends after its answer and before
  the handshake is refused: a man in the middle could plant messages there that would later
  read as if they came over TLS (CVE-2021-23222). `verify-ca` checks the chain against the root
  certificate file; `verify-full` also checks the host name. `require` and `prefer` encrypt
  without checking anything, as in libpq; WalStream's `requireTls` warnings treat them as
  unverified, as they do for pgjdbc.
- **Passwords only** (`Authenticator`). SCRAM-SHA-256 (RFC 5802 and 7677, with SASLprep from
  RFC 4013, without channel binding), MD5, and clear text only over TLS that verified the server
  (`verify-ca` or `verify-full`): without TLS anyone on the path reads it, and over TLS that
  checks nothing a man in the middle can ask for it (pgjdbc sends it whenever asked, unless
  `requireAuth` leaves it out). With
  SCRAM, the server must prove it knows the password too (its signature in the final message);
  a server that says authentication succeeded without completing the SCRAM exchange it started
  is refused. A server may run one SCRAM exchange, with at most 10,000,000 iterations: each
  costs the client seconds of hashing, so a hostile server cannot ask again and again. Every
  wait of the startup, and of the end of the copy, holds its deadline even while the server
  keeps sending.
- **`requireAuth` from the URL, as pgjdbc reads it.** pgjdbc 42.7 restricts the methods a
  server may ask for with the URL's `requireAuth` (libpq's `require_auth`): `scram-sha-256`
  allows only that, `!password,!none` everything but those. The native client reads the same
  setting with pgjdbc's own parser and refuses, before answering, a method it leaves out,
  including a server that says authentication succeeded without asking for anything (`none`).
  So one setting holds on every connection WalStream opens, pgjdbc's and its own. Kerberos and
  SSPI, which only pgjdbc speaks, are dropped from the list; a list left with none of the
  native client's methods stops the configuration from loading.
- **Errors as pgjdbc reports them.** Every failure is an `SQLException` with a SQLSTATE: the
  server's own from its `ErrorResponse` (`42704` for a missing slot, `55006` for one in use,
  `28P01` for a wrong password), or `08001` (cannot connect), `08006` (the connection broke),
  `08P01` (the server broke the protocol, a message shorter than it says included) and `28000`
  (the client refused to authenticate).
  `ReplicationSource` maps both clients' errors the same way.
- **Stopping.** `close()` sends `CopyDone`, waits up to 5 seconds for the server to finish, then
  sends `Terminate`. `abort()` closes the socket at once, for a connection presumed dead.

## Consequences

- The two clients are interchangeable for everything WalStream does, and the integration tests
  prove it by running the replication and network chaos tests with each. A reader of the code
  can follow a change from the socket (`Inbox`) to the event without leaving the project.
- WalStream now ships Netty in `walstream-postgres`' runtime. It already did through Lettuce,
  for the Redis sink, but only in that module.
- Some URL settings work only with `pgjdbc`: client certificates above all. Moving to `native`
  with such a URL fails at start, with the setting named, never silently.
- Without `verify-ca` or `verify-full`, and without `requireAuth`, a man in the middle chooses
  the method, as with libpq and pgjdbc by default: it can ask the native client for MD5, or
  SCRAM with one iteration, and attack the answer offline, or say authentication succeeded and
  send changes of its own. It can also ask for the clear text on one of pgjdbc's connections
  (slots, snapshots, heartbeats, the liveness query, the leader lock), which use the same URL:
  the native client's own refusal protects only its connection. `requireAuth=scram-sha-256`
  closes the clear text, MD5 and the skipped authentication on every connection; a SCRAM
  exchange with a man in the middle remains open to an offline attack on its answer.
- **No channel binding yet.** pgjdbc's `channelBinding=require` (SCRAM-SHA-256-PLUS, which ties
  the exchange to the server's certificate) defeats a man in the middle even without checking
  the certificate. The native client does not speak SCRAM-SHA-256-PLUS, so it refuses that
  setting rather than ignore it: with `replicationClient: native`, the protection that holds on
  every connection is checking the server, `verify-ca` or, better, `verify-full`, which is what
  `requireTls` demands.
- The native client is new code doing security work (TLS, SCRAM) that pgjdbc has done for years.
  That is why it is not the default. Its checks are tested against fixed vectors and a real
  server, but it has not had pgjdbc's years of use.
- Two code paths to keep in step: a feature of the stream (a new protocol version, a new
  message) must be added to both.

## How it is tested

- Unit tests: SCRAM against RFC 7677's example exchange, SASLprep against RFC 4013's cases, MD5
  against a known hash, and `ReplicationConnection` against a fake server on a local socket:
  authenticating, streaming `XLogData` and answering a keepalive, a server that skips SCRAM's
  proof or starts a second exchange, clear text without TLS, a server without TLS when it is
  required, bytes injected after the TLS answer, a truncated message, a large message before the
  server is ready, the server's errors with their SQLSTATE, moving on to the next host when one
  is down or refuses, and a close the server never answers. `InboxTest` checks the pause and
  resume, empty messages, what arrived before the connection closed, deadlines, and that a
  wait ends as soon as a message arrives or the connection ended and leaves the message first in
  line;
  `FrameDecoderTest` a 20 MiB message that arrives in pieces. `NativeConnectionSettingsTest`
  reads URLs: hosts, IPv6, the TLS modes, the default root certificate on each system,
  `requireAuth`, and every setting refused. The fake server also checks that a method
  `requireAuth` leaves out, or no authentication at all, is refused.
- `ReplicationSourceIT` and `NetworkChaosIT` run with both clients: streaming, replay without
  confirmation, confirmation, a missing slot, a slot in use, a dropped connection, a quiet
  stream and a network that silently swallows packets.
- `ReplicationConnectionIT`, against a PostgreSQL with TLS and a role for each password method: a
  whole capture over `verify-full` that moves the slot, `verify-full` refusing a host name the
  certificate does not carry while `verify-ca` accepts it, a certificate signed by another
  root, MD5, clear text refused without TLS and over unverified TLS and sent over verified TLS,
  MD5 refused when `requireAuth` allows only SCRAM, and a wrong password.
- `ConfigLoaderTest` and `WalStreamCliTest`: choosing the client, and refusing an unknown one or
  a client certificate in the URL.
