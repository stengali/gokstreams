# gokstreams

Stateful processing of Apache Kafka topics in pure Go: running totals that
survive crashes, without a C library and without Java.

**Status: early, unfinished work. Do not use it for anything that matters.**

## What it does today

You write one function that handles one record. It can read and change saved
state, and emit results. The library looks after the rest:

- The Kafka broker shares the partitions out among the running members (the
  "streams" group protocol, KIP-1071, so it needs Kafka 4.2 or newer).
- Every state change is also written to a compacted Kafka topic. When a member
  dies, another one rebuilds the state from there.
- Results, state changes and the input position are saved in one Kafka
  transaction, so either all of them count or none do.

`gokstreams.Run(ctx, config)` can be a program of its own
([cmd/worker](cmd/worker)) or one goroutine inside your service
([examples/inside-service](examples/inside-service)). The processing code is the
same in both.

## How it is tested

`cmd/chaos` writes input while it kills workers with `kill -9`, freezes them
long enough to be declared dead, stops them, and makes them die in the middle of
a commit. Then it recounts the input on its own and demands that the output
holds exactly the expected list of totals for every key.

One run of that, on Kafka 4.4 with a single broker on one machine: three groups
of three workers, 160,400 records, 69 kills, freezes, stops and crashes. All
three groups matched the recount exactly. So did the same totals written with
Java Kafka Streams ([compare/java](compare/java)), which was not being killed. A
control group with transactions turned off failed, with 485 of 3,000 totals wrong.

    go build -o bin/ ./cmd/...
    ./bin/chaos run        # needs a Kafka 4.2+ broker on localhost:9092

To see workers declared dead within seconds, set
`group.streams.min.session.timeout.ms=3000` and
`group.streams.session.timeout.ms=6000` on the broker.

## Known problems and missing parts

- **When Kafka itself is killed and restarted, recovery can hang.** Seen in
  testing and being investigated.
- Time windows and joins are not written yet.
- State lives in memory only, and a new owner reads all of it back.
- While a member rebuilds state, its other partitions wait.
- Not tested with several brokers, large state, or long runs.

Apache Kafka is a trademark of the Apache Software Foundation. This project is
not affiliated with it.
