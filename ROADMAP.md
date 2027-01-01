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
| Joins of two streams: inner, left, outer | Kafka Streams, Flink |
| Join of a stream with a table: inner, left | Kafka Streams, Goka |
| Regroup by another key within one program | Kafka Streams, Goka, Quix Streams |
| Global tables: a small table, whole on every worker | Kafka Streams |
| Distinct counts, frequent items, quantiles as saved sketches | Flink and Kafka Streams through add-ons |

## Next, in this order

| Feature | Seen in |
| --- | --- |
| Patterns of events: this, then that, within five minutes (separate package) | Flink CEP, Varpulis |

## Later

| Feature | Why not sooner |
| --- | --- |
| Joins of two tables, also by foreign key | Needs regrouping first |
| State that expires by itself (time to live) | Timers can do it by hand |
| Calls to slow outside services without holding up the partition | Order and retries need care |
| Waiting a set time for a quiet input | The grace period covers most cases |
| Topics chosen by a name pattern | Rarely needed |
| Changing the number of partitions of a running program | Kafka Streams cannot either |
| Moving state between program versions (Flink's savepoints) | Large; the changelog covers restarts |
| Changing the stores or steps of a running program without a new name | Kafka 4.4 refuses it for this kind of group |
| State kept in object storage, to start new workers quickly | Large |

## Not planned

| Feature | Why |
| --- | --- |
| SQL | Flink, RisingWave and Arroyo do this well; this is a library for Go code |
| A cluster or scheduler of its own | Kafka shares out the work, and you already run your services |
| Connectors for many other systems | Kafka Connect has them |
| Brokers older than Kafka 4.2 | They cannot share out the work the way this library needs |
