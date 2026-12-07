# ADR-0009: A silent replication connection fails the run

- Status: Accepted
- Date: 2026-11-26

## Context

The network chaos tests put Toxiproxy between WalStream and PostgreSQL (`NetworkChaosIT`). Latency, jitter and a
dropped connection behaved as designed: the first slows the stream down without reordering it,
the second fails the run at once and the next run resumes without losing anything. A network
that drops every packet without closing the connection did not: WalStream kept "streaming"
forever, its status stuck at `STREAMING`, while PostgreSQL had long since closed its end after
`wal_sender_timeout`.

From the client's side, a black hole is indistinguishable from a quiet database:

- `PGReplicationStream.readPending()` never blocks; it reports "nothing yet" in both cases.
- Status updates are small writes that the kernel accepts into the socket buffer, so sending them
  does not fail either.
- TCP keepalive is on, but the operating system's defaults notice a dead peer after about two
  hours.
- PostgreSQL sends its own keepalives only when it has heard nothing from the client for half of
  `wal_sender_timeout`. WalStream answers every 10 seconds, so the server stays silent on an idle
  stream, and pgjdbc consumes those keepalives without telling the caller anyway.

Real networks do this: a firewall or NAT that forgets the connection, a load balancer that
blackholes a drained backend, a VM migrated to another host.

## Decision

- **Heartbeats double as a liveness probe.** Since ADR-0008, `walstream run` writes a logical
  message to the WAL every `heartbeat.interval`, and with PostgreSQL 14+ it comes back through
  the stream. So while heartbeats are on, a healthy stream receives something at least every
  interval, and a stream that receives nothing for much longer is not healthy.
- **`heartbeat.timeout`** (5 minutes by default, `0s` for no limit, at least twice the interval,
  at most a day): when `ReplicationSource` has received nothing for that long while waiting for
  data, it suspects the connection.
- **Silence is a suspicion, the server settles it.** A suspected stream opens a short-lived
  regular connection (it times out after the silence timeout, 30 seconds at most) and reads
  `active_pid` from `pg_replication_slots` for its slot. If that is the backend PID of its own
  replication connection, the server is alive and simply has nothing to send yet: it is still
  decoding a large transaction, or the heartbeats cannot be written (a standby, a read-only
  server). The wait then starts over. If the query fails, or the slot is idle or held by another
  process, the run fails with an `SQLException` with SQLSTATE `08006` (connection failure), like
  any other broken connection. On a real partition the probe cannot connect either, so it fails
  within its own timeout.
- **Only time spent reading counts.** The clock restarts after the handler returns, so a sink
  that holds the reader up (backpressure, a paused sink) is never mistaken for a silent server.
- **The connection is aborted, not closed.** Closing a pgjdbc replication stream sends `CopyDone`
  and waits for the server's answer, which would block forever on the same dead network.
  `Connection.abort` closes the socket at once.
- **On with or without heartbeats, on any supported version.** The check first shipped only with
  heartbeats on and PostgreSQL 14+, the cases where silence alone proves a dead connection. Since
  the probe settles every suspicion, silence only decides when to ask, so the check is also on
  without heartbeats (`walstream watch`) and on PostgreSQL 13, which does not stream them. On a
  quiet database it then asks once per timeout; `heartbeat.timeout: 0s` turns it off.
- **No reconnection inside the process.** A failed run exits with code `1`; the supervisor
  (systemd, Kubernetes, `restart: on-failure`) starts it again and it resumes from the confirmed
  position, which is what it already does for a dropped connection.

## Alternatives considered

- **A socket timeout on the replication connection.** It does not help: `readPending` sets its
  own one-millisecond timeout while peeking for data and restores it afterwards, and writes are
  not covered by socket timeouts at all. It would also break `CREATE_REPLICATION_SLOT`, which can
  rightly wait for long-running transactions to finish.
- **Asking the server for a reply on every status update** and timing the replies. pgjdbc handles
  keepalive messages internally and exposes no time of the last one received.
- **Checking that each heartbeat comes back** (written at time T, seen in the stream by T + n).
  More precise, but a real partition also breaks the regular connection that writes the
  heartbeats, and then nothing is written to wait for.
- **Failing on silence alone, without the probe.** Simpler, but a transaction large enough keeps
  the server reading its WAL for longer than the timeout before it sends anything, and so does a
  server where heartbeats cannot be written; both would fail on every retry. The probe costs one
  connection per timeout, and only while the stream is silent.
- **Reconnecting in a loop inside the engine.** It duplicates what every supervisor does, and the
  engine is single-use by design: a fresh run re-validates the slot and publication.
- **A shorter default timeout.** With the probe, a shorter one would be safe, but each expiry on
  a stream that is merely busy opens a connection. Five minutes is ten default intervals: a dead
  connection is found within minutes instead of hours, and a healthy one is probed rarely.

## Consequences

- A black-holed connection is now detected within `heartbeat.timeout` plus the probe's timeout;
  `NetworkChaosIT` checks it with a 3-second timeout, and fails, hanging, when the check is
  removed. It also checks that a quiet but healthy stream with a 1-second timeout and no
  heartbeats survives several expiries, which only the probe allows.
- `heartbeat.timeout` is a new key of the YAML configuration; `CaptureOptions` carries it as
  `heartbeatTimeout`, and `ReplicationSource` takes a silence timeout.
- `walstream watch`, which has no heartbeats, fails on a silent connection after the default
  5 minutes too. `NetworkChaosIT` runs the black-hole case with and without heartbeats.
- The probe needs the role to read `pg_replication_slots`, which any role can, and one free
  connection slot on the server while the stream is silent.

## Updates

- `heartbeat.timeout` is now `heartbeat.silenceTimeout` (ADR-0013). A heartbeat that fails shows
  in `/status` as `heartbeatFailure`; on a read-only server they stop for the run.
