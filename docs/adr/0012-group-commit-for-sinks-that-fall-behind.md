# ADR-0012: Group commit for sinks that fall behind

- Status: Accepted
- Date: 2026-11-26

## Context

The file sink forced every transaction to disk on its own: one `fsync` per transaction. The
load test of ADR-0010 showed what that costs. Draining a backlog lost about a tenth of the
throughput against a sink that discards. With a steady stream of single-row transactions, the
median latency was the same as without a disk (2 ms), but the p99 was 0.66 s, because a
transaction that arrived behind a slow `fsync` waited for it, and then for its own.

ADR-0010 deferred merging queued transactions into one write, because the `Sink` contract hands
over one transaction per call, and retries and dead letters work per transaction.

## Decision

- **An opt-in SPI, `GroupCommitSink`**, extends `Sink` with `deliverGroup(List<TransactionBatch>)`:
  every batch delivered, as durably as `deliver` would, or none counts as delivered. `Sink` itself
  does not change, so the webhook, Redis and stdout sinks are untouched.
- **Groups form only from what is already queued.** After taking a transaction, a partition's
  thread also takes the ones that were already waiting behind it. A sink that keeps up gets one
  transaction per call, as before, with no timer and no added wait; only one that fell behind
  gets groups, and then exactly the ones it would otherwise have delivered one after another.
- **A group is bounded.** It holds no more than the transactions queued when it started, so a
  producer that keeps pace cannot stretch it, and no more than 10,000 events besides the first
  transaction (an empty transaction counts as one). It never crosses a barrier (ADR-0005), so the
  order rules for partitioned sinks hold.
- **A failed group is split again.** If `deliverGroup` fails, retryably or not, its transactions
  are delivered one at a time with `deliver`, each with its own retries and dead letters, so one
  bad transaction does not take the others to the dead letter queue. The listener hears the
  failed group as a retry, so it shows in `walstream_sink_retries_total`. A fatal failure stops
  the sink, as before.
- **Not with `maxBatchSize`.** A group spans transactions, which a maximum batch size per call
  would not respect, so a sink with one is never grouped.
- **The file sink appends a group with one `fsync`.** It turns each transaction into JSON as it
  writes it, so memory holds one transaction's lines at a time, not the group's. A failed write,
  or a transaction that cannot be turned into JSON, cuts the whole group back off the file.
- **Positions are reported per transaction**, in order, after the group is on disk, exactly as if
  each had been delivered alone.

## Alternatives considered

- **A linger timer** (wait up to N ms for more transactions). It adds latency to a sink that keeps
  up, which is exactly when latency matters, and it gains nothing that the queue does not already
  give a sink that falls behind.
- **Changing `Sink.deliver` to take a list.** That would change every sink, and the retry and
  dead letter rules, for the one sink that benefits.
- **Coalescing `fsync` calls inside `AppendOnlyFile` only.** It already merges the `fsync` of
  concurrent appends from different partitions, but one partition appends from a single thread,
  so on its own it never has two appends to merge.

## Consequences

- The file sink pays one `fsync` per group instead of per transaction when it falls behind. The
  numbers are in [docs/benchmarks.md](../benchmarks.md).
- A sink, or a decorator around one (the load test's `LatencySink`), must implement
  `GroupCommitSink` to be grouped: wrapping a grouping sink in a plain `Sink` silently turns
  grouping off.
- A group that fails costs one wasted attempt before the transactions go one by one, and shows
  as a retry.

## Updates

- The group's bound is now `sinks[].maxGroupEvents` (10,000 by default), and the stdout sink
  groups too.
