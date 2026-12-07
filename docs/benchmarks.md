# Benchmarks

How fast WalStream is, what it costs PostgreSQL, and where the time goes. The method, and the
changes these measurements led to, are in
[ADR-0010](adr/0010-how-performance-is-measured.md). To reproduce:

```bash
./gradlew :walstream-benchmarks:jmh        # about 3 minutes
./gradlew :walstream-benchmarks:loadTest   # needs Docker, about 3 minutes
./gradlew :walstream-benchmarks:loadTest -Pwalstream.load.soak-minutes=60   # adds an hour-long soak
./gradlew :walstream-benchmarks:loadTest -Pwalstream.load.big-transaction-rows=2000000 -Pwalstream.load.heap=4g
    # adds one 2-million-row transaction amid steady writes, to the file sink (1 and 4 partitions),
    # a Redis stream and a webhook, with the heap's peak from JFR
```

## Machine

A laptop: Windows 11 on 12 logical CPUs, Java 25.0.5 (Temurin), PostgreSQL 18.7 (`postgres:18-alpine`)
in Docker Desktop with `fsync` on. PostgreSQL, the application inserting rows and WalStream all
run on it at once, so every number below is a floor for separate hosts.

## The hot path (JMH)

Three forks, each with 3 warm-up and 5 measured iterations of one second, so 15 measurements per
benchmark from three separate JVMs; average time per operation, with JMH's 99.9 % confidence
interval, and the bytes allocated per operation (`-prof gc`). The input is a `prices` row of
five columns (`int8` key, `int8`, `numeric(12,2)`, `text`, `timestamptz`).

| Benchmark | Time per operation | Allocated per operation |
|---|---|---|
| Decode a `Begin` | 9.5 ± 0.5 ns | 80 B |
| Decode a `Commit` | 18.7 ± 0.2 ns | 160 B |
| Decode an `Update` | 96 ± 1 ns | 552 B |
| Decode an `Insert` | 106 ± 35 ns | 544 B |
| Decode a `Relation` | 165 ± 5 ns | 776 B |
| Decode and assemble a 100-row transaction, per event | 1.16 ± 0.04 µs | 3,028 B |
| Write one event as JSON | 1.18 ± 0.33 µs | 976 B |

Decoding is cheap; turning text values into typed ones (`numeric`, `timestamptz`) and building
the event is most of the 1.2 µs, and most of the 3 KB it allocates. One reading thread could
produce about 850,000 events per second, and one sink thread serialize about as many: neither is
what limits WalStream end to end. The wide intervals for `Insert` and JSON are differences
between forks (the JIT does not settle on the same code in every JVM), which one fork hid. The
allocation is exact and the same in every fork; it is short-lived garbage that a young
collection clears.

## End to end (load test)

`LoadTest`, three runs on the machine above with no build or other benchmark running. Each run
inserts 200,000 rows from 4 writers in transactions of 100 rows (a `bench_prices` row:
`bigserial` key, `int8`, `numeric(12,2)`, `text`, `timestamptz` and the `int8` send time),
streamed to one sink partition. The file sink groups the transactions that wait in its queue
into one `fsync` ([ADR-0012](adr/0012-group-commit-for-sinks-that-fall-behind.md)). The table
gives the median and, in brackets, the lowest and highest of the three runs.

| Measure | Median [range] |
|---|---|
| Inserts/s, PostgreSQL alone | 114,784 [104,505 – 120,691] |
| Inserts/s, with an idle slot (nobody reading) | 119,563 [114,068 – 120,247] |
| Inserts/s, with WalStream streaming to the file sink | 98,668 [93,627 – 100,053] (−18.2 % [−4.3 – −18.4]) |
| Events/s end to end, during that burst | 53,548 [51,178 – 55,638] |
| Events/s draining a backlog, file sink (`fsync` per group of transactions) | **69,986** [69,418 – 76,792] |
| Events/s draining a backlog, sink that discards | 75,630 [66,633 – 77,732] |
| Most WAL the slot was behind during the burst | 22.4 MiB [22.4 – 22.8] |
| Latency during the burst, p50 / p99 / max | 1,452 / 1,719 / 1,722 ms |
| Latency, steady single-row transactions, file sink, p50 / p99 / p99.9 / max | **2.0 / 16.1** / 22.3 / 174.5 ms |
| Latency, steady single-row transactions, sink that discards, p50 / p99 / p99.9 / max | 1.6 / 10.6 / 31.6 / 120.0 ms |

Latency is from right before the writer's commit to right after the sink delivered (for the file
sink, after its `fsync`). The steady runs aim at 1,000 transactions per second from one
connection; with a commit each, that connection managed 664 [651 – 713] per second to the file
sink and 497 [466 – 729] to the one that discards, and the latency is at that rate. The file
sink's p99 was 10.7 and 16.1 ms in two runs and 443.1 ms in the third.

The three requested numbers:

- **Events per second: 70,000 to the file sink**, draining a backlog with an `fsync` per group
  of transactions; the MVP asked for 10,000. With the application writing at full speed at the
  same time, on the same machine, 54,000.
- **Lag p99: 16 ms** from commit to delivery for a steady stream to the file sink, with every
  transaction on disk before it counts; 11 ms when the sink does not touch the disk.
- **Overhead on PostgreSQL: none measurable for a slot alone, about 18 % of insert throughput
  with WalStream streaming.**

Reading them:

- **An idle slot costs nothing measurable.** The runs with an idle slot were as fast as those
  without one, or faster; they run later, on a warmer database, and the difference is that and
  noise. A slot only keeps WAL around; nobody decodes it until someone reads.
- **The 18 % is shared CPU.** With WalStream reading, PostgreSQL's WAL sender decodes every
  change in its own process, and WalStream builds and writes the events, on the cores the
  application and PostgreSQL also use. On separate hosts only the WAL sender stays. One run
  showed 4 %: on a shared laptop the range is wide, and the median is the number to quote.
- **The drain is bounded by the WAL sender, not by WalStream or the disk.** One WAL sender
  decodes the WAL in a single process; WalStream's reading thread could take about 850,000
  events/s according to JMH, and the sink that discards still only reaches about 76,000. Before
  group commit, forcing each transaction to disk cost the drain about a tenth; now the file sink
  is within the noise of the sink that discards (faster in one run, 1 % and 7 % slower in the
  others). The medians are lower than in the first measurement for both sinks alike: that is
  the machine on the day, not the code.
- **The burst latency is a queue, not a cost per event.** The writers insert about 99,000 rows
  per second for two seconds while WalStream streams 54,000, so the slot falls behind (22.4 MiB
  at most) and the last rows wait for those ahead of them. It drains at once when the burst ends.
- **Group commit took the file sink's tail from 0.66 s to 16 ms.** Before, about one transaction
  in a hundred waited behind a slow `fsync` on this laptop (Windows, NTFS, an antivirus scanning
  the file) and then paid its own; now the transactions that queue up behind a slow `fsync` share
  the next one. A single slow `fsync` still delays what arrives during it, which is the 443 ms
  run: grouping cannot make the disk faster, only stop the queue from paying for it once per
  transaction.
