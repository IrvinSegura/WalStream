# ADR-0013: Names that say what they mean

- Status: Accepted
- Date: 2026-11-29

## Context

Several names had drifted from what they name, or from each other. The JSON envelope wrote
`db`, `lsn` and `commitTs` while the model said `database`, `commitLsn` and `commitTime`. The
YAML called a webhook's address `url` and Redis's `uri`. `queueCapacity` sat under `source`,
although each sink has its own queues. `heartbeat.timeout` is not about heartbeats: it is how long
the stream may bring nothing at all. Metric names such as `walstream_events_total` read like
`walstream_sink_events_total`. The admin API used verbs in its paths (`/sinks/{name}/pause`) and a
singular collection (`/snapshot`). "Watermark" meant both what every sink delivered and the
messages a table snapshot writes to the WAL (ADR-0011).

Nothing outside this repository depends on these names yet, so it is the cheapest time to change
them, once, together.

## Decision

Rename, without aliases:

| Before | After |
|---|---|
| JSON `source.db`, `source.lsn`, `source.commitTs` | `source.database`, `source.commitLsn`, `source.commitTime` |
| YAML `source.queueCapacity` | `sinks[].queueCapacity`, with `sinks[].maxGroupEvents` beside it |
| YAML `source.heartbeat.timeout` | `source.heartbeat.silenceTimeout` |
| YAML redis `uri` | `url`, as for webhooks |
| `walstream_events_total`, `walstream_queue_depth` | `walstream_captured_events_total`, `walstream_sink_queue_depth` |
| `POST /sinks/{name}/pause`, `/resume` | `PUT` and `DELETE /sinks/{name}/paused` |
| `POST /snapshot?table=` | `POST /snapshots?table=` |
| `safeLsn` (status, code) | `deliveredLsn` |
| `DeliveryWatermark` | `DeliveryProgress` |
| `SnapshotAssembler` `batchSize` | `maxEventsPerBatch` |
| `CaptureOptions.withHeartbeatInterval`, `withHeartbeatTimeout` | `withHeartbeat(interval, silenceTimeout)`, both at once |
| module `integration-tests` | `walstream-integration-tests` |
| `LoopbackPorts.only` | `LoopbackPorts.bindToLoopback` |

- **An old configuration key fails with a hint**, not a bare "unknown key": `queueCapacity`
  under `source` says it moved to each sink, `heartbeat.timeout` says it was renamed
  `silenceTimeout`, and a Redis `uri` says it is now `url`. A configuration that would run with
  a different meaning never loads silently.
- **No aliases** for routes, metrics or JSON fields. Each would have to be documented, tested and
  later removed, for consumers that do not exist yet.

## Alternatives considered

- **Keeping the old names next to the new ones for a release.** Worth it once there are users;
  today it only doubles what has to be explained.
- **Renaming only the configuration.** The JSON envelope is the contract consumers parse, so a
  mismatch there costs the most; fixing it later is what would break someone.

## Consequences

- A consumer of the JSON, a dashboard or an alert written against the old names has to change.
  The Grafana dashboard in `deploy/` and the README use the new ones.
- Configuration files with the old keys refuse to load, each with the key to use instead.
- ADRs written before this one keep the old names, with a note where they appear.
