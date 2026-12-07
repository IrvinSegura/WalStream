# ADR-0010: How performance is measured

- Status: Accepted
- Date: 2026-11-26

## Context

The project asks for published numbers: events per second, lag p99 and the overhead
on PostgreSQL, and the MVP asks for at least 10,000 events/s to the file sink on a laptop.
Numbers like these are easy to get wrong: a microbenchmark that the JIT optimizes away, a load
test whose writers and reader share a clock that drifts, or an end-to-end figure that measures
the disk and is reported as WalStream's.

## Decision

- **A new `walstream-benchmarks` module**, compiled by `build` (so it never rots) but run only on
  demand through two Gradle tasks, `jmh` and `loadTest`. Neither runs in CI: shared runners make
  timing meaningless.
- **JMH for the hot path**, wired by hand (`jmh-core` plus its annotation processor and a
  `JavaExec` task) rather than through a Gradle plugin, which would be one more dependency to keep
  in step with Gradle. Three benchmarks, each returning its result so nothing is optimized away:
  - `DecoderBenchmark`: one message of each common kind, bytes to a typed message.
  - `TransactionBenchmark`: the reading thread's work per event, decoding and assembling a
    100-row transaction (`@OperationsPerInvocation(100)`).
  - `ChangeEventJsonBenchmark`: a sink thread's work per event, one event to JSON.

  Their input is encoded byte for byte by `PgOutputMessages` for a typical five-column row; the
  decoder's golden-file tests already prove it reads real captures the same way.
- **An end-to-end load test (`LoadTest`)** against PostgreSQL 18 in Docker, with `fsync` on. It
  measures, in one run:
  - the application's insert rate with no slot, with a slot nobody reads, and with WalStream
    streaming (the overhead on PostgreSQL);
  - events per second end to end during that burst, and while draining a backlog with nothing
    else running;
  - the same drain to a sink that discards, which isolates WalStream from the disk;
  - latency at a steady 1,000 single-row transactions per second (the report gives the rate the
    writer achieved), to both sinks, and during the burst;
  - the most WAL the slot fell behind, sampled every 100 ms.
- **Latency on one clock.** Each row carries `sent_nanos`, the writer's `System.nanoTime()` right
  before its commit, and a sink wrapper subtracts it from its own `System.nanoTime()` once the
  delegate has delivered. Writer and sink run in the same JVM, so no clock skew between the host
  and the Docker VM can creep in; the commit timestamp PostgreSQL sends would be on another clock.
- **The numbers in [docs/benchmarks.md](../benchmarks.md) are the median of three runs**, with
  the machine described, and are re-measured when the hot path changes.

## Decisions the measurements led to

- **The idle poll is adaptive: 1 ms, then 10 ms.** Draining a backlog to the discarding sink,
  the reader spent its time asleep: the server sends in bursts, and each time the socket ran dry
  the reader slept 10 ms. With 1 ms the drain rate rose by about a quarter. To keep an idle
  stream from waking 1,000 times a second for nothing, the reader sleeps 1 ms for its first 100
  empty polls in a row and 10 ms after that, and goes back to 1 ms as soon as anything arrives.
  A stream that is draining never sees the 10 ms pause; one that has been quiet for about a
  tenth of a second costs what it did before.
- **WalStream is warmed up before it is measured.** A first drain of a tenth of the backlog to
  the discarding sink runs before any number is taken, so the JIT's work is not counted as
  WalStream's speed.
- **Group commit came after the first measurement.** The first numbers had the file sink force
  each transaction to disk on its own, which cost the drain about a tenth and made most of its
  tail latency. [ADR-0012](0012-group-commit-for-sinks-that-fall-behind.md) gives a sink that falls
  behind the queued transactions as one group with one `fsync`; the load test keeps it on (its
  latency wrapper is a `GroupCommitSink` too), and the numbers published are from after it.
- **JSON serialization creates a generator per event.** At about 1.6 µs per event it is not the
  bottleneck; it is the first thing to revisit if the sinks ever are.

## Alternatives considered

- **The `me.champeau.jmh` Gradle plugin.** Convenient, but JMH needs only a processor and a main
  class.
- **`pgbench` for the overhead.** It measures PostgreSQL's own workload, not the application's
  inserts that WalStream then has to stream, and would need its own scripts and schema.
- **PostgreSQL's commit timestamp for latency.** It lives on the Docker VM's clock; on Docker
  Desktop that clock and the host's can differ by more than the latency being measured.

## Consequences

- `./gradlew build` compiles the benchmarks but runs neither; `jmh` takes about 2 minutes and
  `loadTest` about 3, and the load test needs Docker.
- Every component of the load test shares one machine, so its numbers are a floor: on separate
  hosts the application and PostgreSQL would not compete with WalStream for CPU.
