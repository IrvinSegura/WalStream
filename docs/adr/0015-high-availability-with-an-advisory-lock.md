# ADR-0015: High availability with an advisory lock

- Status: Accepted
- Date: 2026-12-01

## Context

One WalStream instance streams one slot. When its machine dies, nothing streams until a
supervisor starts it again somewhere, and WAL piles up on the source meanwhile. The original design
listed, as an optional phase, two instances with a leader elected through a PostgreSQL advisory
lock: the second one waits, and takes over within seconds.

PostgreSQL already refuses to stream a slot to two connections at once (`55006`, object in use).
That alone keeps two instances from reading the same slot together, but it does not elect
anyone: the second instance would fail and be restarted in a loop, or retry on its own with no
way to tell a crashed leader from a live one.

## Decision

- **The leader is whoever holds a session-level advisory lock** on the source database, taken
  with `pg_try_advisory_lock` on a regular connection of its own (`LeaderLock`, in
  `walstream-postgres`). Its key is the first 8 bytes of a SHA-256 of `walstream.leader:` and the
  slot's name, so instances sharing a slot compete for one lock, instances of other slots never
  do, and every version derives the same key without asking the server. Each instance keeps that
  connection open, as a standby too, so trying again costs one query, not a new session.
- **The server notices a vanished leader within a few intervals.** The lock lives as long as its
  backend, and an idle backend whose client vanished without closing the connection (a machine
  that lost power, a network cut) lives until the server's TCP keepalives give up: two hours by
  default on Linux. The lock's connection therefore sets `tcp_keepalives_idle` and
  `tcp_keepalives_interval` to the check interval, `tcp_keepalives_count` to 3 and
  `tcp_user_timeout` to three intervals, so the server drops it, and the lock, after about four
  intervals.
- **The lock only elects; the slot is the fence.** The lock lives as long as its connection, so
  when the leader or its connection dies, the server releases it. A new leader may then start
  while the old leader's replication connection is still open on the server (until
  `wal_sender_timeout`, or until the old leader notices and stops): `START_REPLICATION` then
  answers `55006`, and `ReplicationSource` already retries that for 90 s (`SLOT_RELEASE_WAIT`).
  No two instances ever stream the slot at once, whatever the lock says.
- **Configured as `highAvailability`**, off by default:

  ```yaml
  highAvailability:
    enabled: true      # by default once the block is there
    checkInterval: 5s  # from 1s to 60s
  ```

  A standby tries to take the lock every `checkInterval`. The leader checks every
  `checkInterval` that it still holds it: a session lock is lost only with its session, so a
  round trip that returns the same backend pid proves it, without reading `pg_locks`. Each try
  and check times out after `checkInterval` too.
- **A leader that loses the lock stops, and fails.** Its engine is stopped as on Ctrl+C: it
  delivers what is queued, confirms it, and closes the stream. `run` then throws an
  `SQLException` with SQLSTATE `08006`, so `walstream run` exits with code `1` and whatever
  supervises it (systemd, Kubernetes, `restart: on-failure`) starts it again, as a standby.
  A check that fails (the database unreachable, a timeout) counts as lost: the lock's connection
  is closed so the server releases the lock if it still had it. This follows ADR-0009: a run that
  cannot trust its connection fails rather than guessing.
- **A standby is healthy.** It shows the phase `STANDBY` in `/status`, `/health` answers `200`
  with `"status": "STANDBY"` (restarting it would not make it lead sooner), and the gauge
  `walstream_standby` is `1`. Its sinks are open but receive nothing; its admin API works, and
  pausing a sink there takes effect once it leads.
- **A lock held by another role is not a leader.** Advisory locks need no privilege, and a held
  lock's key shows in `pg_locks`, so any role that can connect to the source database can take
  the lock first and keep every instance waiting while the slot retains WAL. A standby that fails
  to take the lock asks who holds it (`pg_locks` joined with `pg_stat_activity`, whose user name
  every role can read); if it is not the role WalStream connects as, the phase is `LOCKED_OUT`,
  `/health` answers `503`, and a warning names that role. All instances must therefore connect as
  the same role.
- **The orchestration lives in `walstream-server`** (`WalStreamApplication`), around the engine,
  which knows nothing about leaders. The CLI's `watch` and `dump` have no high availability.

## Consequences

- Delivery stays at least once (ADR-0004). When the leader changes, the new one starts from the
  slot's confirmed position, so it may deliver again what the old one delivered but had not
  confirmed: the same events with the same ids, which consumers already drop. Between the moment
  the lock is lost and the moment the old leader notices (up to twice `checkInterval`), the old
  leader may still deliver what it had read. For the `jdbc` sink (ADR-0014) that is still exactly
  once, since its offset row is locked and checked in the destination's transaction.
- A takeover takes up to `checkInterval` for the standby to win the lock, plus however long the
  server takes to release the lock and the slot: at once after a clean stop or a crash of the
  process; after a machine vanishes or the network is cut, about four check intervals for the
  lock and up to `wal_sender_timeout` (60 s by default) for the slot.
- The lock and the slot must live on the same server. On a failover of the source itself
  (PostgreSQL 17 can sync slots to a standby), both instances reconnect to the new primary, and
  the first to take the lock there leads.
- Each instance needs its own admin port, and sinks that write local files (`file`, dead letter
  queues) write on each instance's own disk; for a file sink, the output is split across the
  instances that led.
- A role that can terminate other backends (`pg_terminate_backend`) can force a takeover by
  ending the leader's lock connection; that is how `HighAvailabilityIT` simulates a lost lock. Any
  role that can connect can take a free lock first (see above): revoke `CONNECT` on the source
  database from `PUBLIC` and grant it only to the roles that need it.
- The lock needs a session of its own on the server, so `jdbcUrl` must reach PostgreSQL directly,
  as the replication connection already requires: through a pooler in transaction mode the lock
  would belong to whichever client last used the backend.

## How it is tested

`LeaderLockTest` covers the key and the arguments. `LeadershipTest` drives the standby and
leader logic with a fake lock and engine: a stop while waiting, an unreachable source reported
once, a lock held by another role, a lost lock failing the run with its cause, and a stop during
a check that must not count as a lost lock. `HighAvailabilityIT` runs two
`WalStreamApplication`s on one slot against a real PostgreSQL:

- the first leads and delivers while the second shows `STANDBY` and delivers nothing; once the
  first stops, the second leads and delivers what follows;
- when the leader's lock connection is terminated, the leader stops with SQLSTATE `08006` and
  the standby takes over;
- a standby stops at once when asked, without ever streaming;
- a role that is not WalStream's takes the free lock, read from `pg_locks`, first: the instance
  shows `LOCKED_OUT`, and leads once that session ends.

`AdminServerTest` checks `/health` for a standby, and `ConfigLoaderTest` the `highAvailability`
block.
