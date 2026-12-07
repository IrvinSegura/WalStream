# ADR-0016: A Kafka sink keyed by row

- Status: Accepted
- Date: 2026-12-01

## Context

Kafka is where many change data capture pipelines end: consumers read a topic per table at their
own pace, replay it, and partition the work by key. The original design listed a Kafka sink as optional,
next to Redis Streams and the JDBC sink.

Kafka keeps the order of records within a partition only. Records with the same key go to the
same partition, so the key decides which changes stay in order.

## Decision

- **A sink of its own, `KafkaSink`, in its own module** (`walstream-sinks-kafka`), like every
  destination with dependencies of its own: the Kafka client brings compression libraries
  (zstd, lz4, snappy) that nothing else needs. Configured as `type: kafka`.
- **One record per event.** The value is the whole event in the format every sink writes
  (`ChangeEventJson`). The key is the row's primary key, as the JSON object of the event's `key`
  (`{"id":991}`), so every change of a row lands in one partition, in commit order. Three headers
  carry `walstream.id`, `walstream.op` and `walstream.table`, so a consumer can drop duplicates
  or route records without parsing the value.
- **An event without a usable key is keyed by its table's name**: a `TRUNCATE`, a table with
  neither a primary key nor a replica identity index, a key column whose large value was not
  sent, or a table whose key is every column (`REPLICA IDENTITY FULL`): that key changes with
  every update, so each version of a row would hash to a partition of its own. The event says so
  (`keyIsWholeRow`, from the table's columns), since a `DELETE` alone cannot tell a whole-row key
  from a primary key. Its table's other such events stay in order with it; its order against the keyed rows of
  the table is not kept, since they live in other partitions.
- **One topic per table by default**, `walstream.{schema}.{table}`, from a template with
  `{db}`, `{schema}` and `{table}`. Kafka allows only ASCII letters, digits, `.`, `_` and `-` in
  topic names, so the names filled in keep letters, digits and `_`, and write every other byte of
  their UTF-8 form as `-` and two hex digits (`.` as `-2E`, `-` as `-2D`). As with the Redis
  sink, two tables never share a topic by accident: schema `a.b` with table `c` is not
  schema `a` with table `b.c`. The filling is shared with the Redis sink (`NameTemplate`) and
  done once per table. A template longer than Kafka's 249 characters is refused when the
  configuration loads; a name that only grows past it with a table's name fails that table's
  batches before anything is sent.
- **At least once, with an idempotent producer.** `enable.idempotence=true` and `acks=all`: a
  record is delivered once every in-sync replica has it, and the producer's own retries never
  duplicate or reorder it. A batch counts as delivered once Kafka acknowledged all its records.
  When some fail, the whole batch is sent again, after the first copy, so the records of a row
  stay in commit order counting duplicates; consumers drop duplicates by `walstream.id`. `send`
  reports most of its failures (no metadata in time, no room in the buffer, a record too large)
  as a future that already failed rather than by throwing, so the sink checks each future as it
  sends and stops at the first failure: a later record of a row is never sent after an earlier
  one failed.
- **No Kafka transactions.** They would make a batch all or none for `read_committed`
  consumers, but a transactional producer runs one transaction at a time, so the partitions of a
  sink, which share one producer, would deliver one after another. They would not make delivery
  exactly once either: that needs the sink's position stored in the same transaction and read
  back on start, as the JDBC sink does (ADR-0014). Partitioned throughput and a simple model won.
- **Every wait is bounded by `timeout`** (10 s by default): `delivery.timeout.ms`,
  `max.block.ms` (how long `send` waits for a topic's metadata or room in the buffer), and the
  whole of `deliver`, sending and waiting, plus a 5 s margin. `request.timeout.ms` is half of it,
  so the producer can send a slow request once more within the timeout. `linger.ms` is 0: a batch is sent whole and then awaited, so lingering would
  only add latency. `maxBatchSize` defaults to 500, as for the other network sinks.
- **Failures are sorted by the client's own exception types.** A `RetriableException` (a timeout,
  a broker or partition leader that is down, too few in-sync replicas, a topic not created yet)
  is retryable. An authentication or authorization failure, or a broker too old, is fatal: every
  later batch would fail the same way. So is a client error that did not come from a broker, such
  as a producer left unusable. Anything else the broker refused (a record too large, an invalid topic)
  goes to the dead letter queue.
- **TLS and SASL.** `tls: true` encrypts and checks the broker's certificate and name
  (`ssl.endpoint.identification.algorithm=https`, set explicitly), against the JVM's trusted
  certificates or a PEM `caFile`. `sasl` takes `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`, with
  the password read from the environment. The password goes into the producer's
  `sasl.jaas.config`, quoted with `"` and `\` escaped; a control character is refused, since a
  line break would end the value and let what follows be read as more options. Without TLS to a
  host, WalStream warns, and refuses with `requireTls: true`, even when the bootstrap servers are
  loopback: the client then connects to the addresses the brokers advertise, which may be
  anywhere.
- **Nothing is sent when the sink opens.** The producer connects on the first batch, so an
  unreachable cluster shows as retryable failures of the first deliveries rather than as a
  failed start. An open-time check would need a call that some clusters' ACLs refuse.
- **Logs.** The Kafka client logs every setting and connection at INFO through SLF4J, which the
  CLI routes to `java.util.logging`; the CLI sets `org.apache.kafka` to WARNING so the banner and
  warnings stay readable. The password never shows: the client prints it as `[hidden]`.

## Consequences

- Consumers must drop duplicates by `walstream.id`, as with every at-least-once sink. Within a
  partition, a duplicate always comes after the first copy, never between a row's later changes.
- Topics are not created by WalStream. With the broker's `auto.create.topics.enable` off, a
  missing topic fails the batch as retryable: it is retried as the sink's `retry` block says
  (once by default, like the other network sinks), then goes to the dead letter queue.
- Kafka refuses a topic whose name differs from an existing one only in `.` and `_`. With the
  default template, schema `a` with table `b_c` and schema `a_b` with table `c` collide, and the
  second table's batches go to the dead letter queue. Writing `_` as `-5F` would avoid it at the
  cost of every table name with an underscore; documenting it won.
- A failure the producer reports later, after the following records were sent (a batch that
  expires in its buffer), can still let a later record of a row in before the retried copy of an
  earlier one. The producer's idempotence fails the later batches of that partition too in the
  usual cases, but this is not tested.
- A change that moves a row to another key (an `UPDATE` of its primary key) is published under
  the new key. The old key's partition gets nothing for it, so a consumer that compacts by key
  keeps the old row: consumers that need it can read `before`.
- With several partitions in WalStream, batches of different rows are sent at the same time
  through the one producer, which keeps up to 5 requests in flight per broker, in order.

## How it is tested

`KafkaSinkTest` runs against the client's `MockProducer`: records, keys (primary, incomplete,
whole row) and headers, topic encoding, the producer's settings (idempotence, `acks=all`,
timeouts, `SASL_SSL`, JAAS escaping), invalid settings, how failures are sorted, and `deliver`
stopping at a record refused at once, failing fatally on an authorization failure or a closed
producer, and retryably on a timeout. `KafkaSinkIT` runs against a real
broker (`apache/kafka:4.4.0`, with automatic topic creation off):

- a row's insert and update land in the same partition, in order, with their ids in a header;
- a missing topic fails the batch as retryable;
- a record over the producer's size limit fails it as not retryable, for the dead letter queue;
- `walstream run` with a `kafka` sink publishes the changes of a published table.

`ConfigLoaderTest` covers the `kafka` block and its TLS warning.
