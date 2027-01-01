# Roadmap

What a stateful stream library can do, and where gokstreams stands. The list was
made by going through Java Kafka Streams 4.4, Apache Flink, Goka (Go), Streamiz
(.NET), Quix Streams, Faust and Bytewax (Python), and Arroyo, RisingWave and
Varpulis (Rust). "Seen in" names examples, not every project that has it.

A feature moves to "works today" only with tests, a crash test if it keeps state,
and an example. Nothing below that heading should be relied on. There are no dates.

## Works today

| Feature | Seen in |
| --- | --- |
| Exactly-once results and state, by Kafka transactions | Kafka Streams, Streamiz, Quix Streams |
| Partitions shared out by the broker (KIP-1071) | Kafka Streams |
| Saved state per key, and ranges of keys | all |
| State on local disk, larger than memory | Kafka Streams, Flink, Goka |
| Read current state from outside, such as from an HTTP handler | Kafka Streams, Goka |
| Warm copies of the state on other workers | Kafka Streams |
| Typed messages: JSON, Avro, Protobuf, with a schema registry (separate module) | Kafka Streams, Quix Streams |
| A test kit that runs without Kafka | Kafka Streams, Goka, Bytewax |
| Metrics for Prometheus, tracing with OpenTelemetry | Kafka Streams, Flink, Goka |
| Records that cannot be processed go to a topic of their own | Kafka Streams |
| Results into Apache Iceberg tables, exactly once, as new rows or newest row per key (separate module) | Flink, RisingWave, Arroyo |
| Runs inside a service or as a worker | Kafka Streams, Goka |
| Fixed and overlapping windows, grace period, late records handed to you | Kafka Streams, Flink, Quix Streams |
| Session windows, and windows that slide with each record | Kafka Streams, Flink, Quix Streams |
| Timers, by record time or by the clock on the wall | Kafka Streams, Flink |
| A window's final value exactly once | Kafka Streams (`suppress`), Flink |
| Patterns of events: this, then that, within five minutes (package `pattern`) | Flink CEP, Varpulis |
| Joins of two tables, also by foreign key | Kafka Streams |
| State that expires by itself (time to live) | Flink, Quix Streams |
| Calls to slow outside services without holding up the partition | Flink (async I/O) |
| Waiting a set time for a quiet input | Kafka Streams |
| A new version of a program, with other stores or steps, takes over the state of the old one | Flink (savepoints) |
| Joins of two streams: inner, left, outer | Kafka Streams, Flink |
| Join of a stream with a table: inner, left | Kafka Streams, Goka |
| Regroup by another key within one program | Kafka Streams, Goka, Quix Streams |
| Global tables: a small table, whole on every worker | Kafka Streams |
| Distinct counts, frequent items, quantiles as saved sketches | Flink and Kafka Streams through add-ons |

## Later

| Feature | Why not sooner |
| --- | --- |
| State kept in object storage, to start new workers quickly | Large |

## Not planned

| Feature | Why |
| --- | --- |
| SQL | Flink, RisingWave and Arroyo do this well; this is a library for Go code |
| A cluster or scheduler of its own | Kafka shares out the work, and you already run your services |
| Connectors for many other systems | Kafka Connect has them |
| Brokers older than Kafka 4.2 | They cannot share out the work the way this library needs |
| Topics chosen by a name pattern | Kafka refuses new inputs for a running program of this kind; a new version can take over instead |
| Changing the number of partitions of a running program | Keys would move away from their state. Kafka Streams cannot either |
