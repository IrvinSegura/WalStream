# ADR-0008: Running as a service: YAML configuration, admin API, metrics and heartbeats

- Status: Accepted; amended by [ADR-0011](0011-incremental-snapshots-with-watermarks.md)
- Date: 2026-11-25

## Context

Until now, WalStream ran as `walstream watch`, printing to stdout, and the other sinks were
only reachable through `CaptureEngine`. To run unattended it needs a configuration file for the
source, the pipeline rules and several sinks; a way for an operator to see whether it keeps up
and to pause one sink; metrics a dashboard can chart; and a way to keep the slot moving when the
published tables are quiet but the rest of the database is not.

## Decision

- **A new `walstream-server` module** holds everything `walstream run` needs on top of the
  engine: `ConfigLoader`, `WalStreamApplication`, `AdminServer` and `WalStreamMetrics`. The CLI
  only parses the arguments and calls it, so the engine stays free of HTTP, YAML and Micrometer.
- **YAML read into a tree, then validated by hand** (Jackson's `YAMLMapper` plus a path-aware
  `ConfigNode`), instead of binding to classes. Every unknown key, duplicate key, missing value
  and out-of-range number fails at start with its full path (`sinks[1].retry.maxAttempts`).
  Secrets are never values in the file: each `...Env` key names an environment variable, and a
  variable that is not set fails at start. Relative paths are resolved against the file's
  directory. Files over 1 MB are refused.
- **The admin API on the JDK's `com.sun.net.httpserver.HttpServer`**, with a virtual thread per
  request, instead of Javalin as the design document sketched. A handful of routes do not need a
  framework, and Javalin would bring Jetty and the Kotlin standard library into a tool that
  otherwise has few dependencies.
  - `GET /health`, `GET /status` and `GET /metrics` are open: they show positions, table names and
    sink names, never row values.
  - `POST /sinks/{name}/pause|resume` need a bearer token of at least 16 characters, read from an
    environment variable and compared in constant time. Without a token configured they answer
    `403`, so a forgotten variable never leaves them open.
  - It listens on `127.0.0.1` by default and has no TLS; exposing it is a job for a proxy.
    Bound to a loopback address it answers only a loopback `Host` (`421` otherwise), against DNS
    rebinding. Connections are capped at 64 and slow or idle ones are cut off, through the JDK
    server's `sun.net.httpserver.*` properties unless they are set on the command line.
- **Pausing a sink is a pause of its workers, not of the stream.** The paused sink's queue fills
  and the dispatcher's backpressure stops reading for everyone, keeping the connection alive.
  The safe position cannot pass what the paused sink has not delivered, so nothing is skipped.
  It is meant for short pauses; the response says so.
- **Metrics with Micrometer and its Prometheus registry**, fed by a `CaptureObserver` the engine
  calls (transactions read, batches delivered, retries, dead letters, heartbeats) and by gauges
  read at scrape time from `CaptureStatus`. Lag is reported two ways: seconds since the commit of
  the newest transaction every sink delivered, and bytes of WAL since the slot's confirmed
  position, polled from `pg_replication_slots` every 5 seconds on its own connection. Unknown
  values are `NaN`, never a misleading zero; a reading older than three intervals counts as
  unknown, so a probe stuck on the network does not show a frozen, healthy-looking lag. Labels are bounded: table, operation, sink and
  partition.
- **Heartbeats through `pg_logical_emit_message(true, 'walstream.heartbeat', slot)`**, every
  30 seconds by default, from a virtual thread of the engine on a regular connection. The message
  is transactional, so it reaches the slot as a transaction of its own; it produces no event and
  is confirmed like any other. The heartbeat and slot-probe connections time out after 30 seconds
  (connecting and every query), so a network that drops packets fails a call rather than freezing
  the thread. It needs only the `REPLICATION` attribute the role already has,
  not a heartbeat table to create and grant.
- **Unchanged TOAST values are filled from the old row** when `REPLICA IDENTITY FULL` sends one,
  so consumers of such tables always get complete rows.

## Alternatives considered

- **Javalin or another framework** for the admin API: see above.
- **A heartbeat table** (`UPDATE walstream_heartbeat SET at = now()`), as Debezium does. It
  needs a table in the user's schema, a grant and its inclusion in the publication; a logical
  message needs none of that and is not stored anywhere.
- **Binding YAML to records with Jackson annotations.** Less code, but the errors name Java
  types rather than the user's keys, and secrets or relative paths still need a pass of their own.
- **Exposing the metrics on a separate port.** One port is simpler to publish and to protect.

## Deferred

- **`POST /snapshot?table=...`** (re-snapshot one table while streaming). ADR-0006 takes the
  initial snapshot from the slot's exported snapshot, which exists only when the slot is created.
  A table re-snapshot during streaming needs watermark-based incremental snapshots (as in
  DBLog): chunks read between low and high watermark messages and merged with the stream. That
  is a design of its own, not a route. Built since, in ADR-0011.
- `watch` keeps its command-line options and has no heartbeats, admin API or metrics: it is the
  interactive tool, `run` the service.

## Consequences

- `walstream run` exits `2` on any configuration error, before connecting.
- The admin API adds a listening socket; its defaults (loopback only, mutations need a token)
  are safe, and the README says what to do before exposing it.
- A paused sink holds WAL on the server like a stalled one; `max_slot_wal_keep_size` still bounds
  it.
- The slot-lag probe opens one more regular connection, and heartbeats another.
- The compose demo (`--profile demo`) builds the image, scrapes it with Prometheus and shows a
  provisioned Grafana dashboard of throughput, lag, delivery time, queues and failures.

## Updates

- Renamed by ADR-0013: `PUT`/`DELETE /sinks/{name}/paused` and `POST /snapshots?table=`.
  `admin.allowedHosts` adds `Host` names to accept besides the loopback ones, also when the API
  listens on a non-loopback address (in Docker), where the check used to be off. `watch
  --confirm` now writes heartbeats too.
