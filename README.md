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

Smaller runs, all with every total right:

- **Three brokers, killing those too:** two groups, 40,400 records, each broker
  killed with `kill -9` and restarted once, on top of the worker kills.
- **Inside a service:** two groups of three processes, two members each, in the
  same process as an HTTP server, 44,000 records. No HTTP request failed.
- **One broker, killed mid-run:** see the first known problem below.

    go build -o bin/ ./cmd/...
    ./bin/chaos run        # needs a Kafka 4.2+ broker on localhost:9092

To see workers declared dead within seconds, set
`group.streams.min.session.timeout.ms=3000` and
`group.streams.session.timeout.ms=6000` on the broker.

## Known problems and missing parts

- **Killing a lone broker can leave partitions stuck, and the library cannot fix
  that by itself.** Kafka 4.4 can forget to write the end marker of a
  transaction while it restarts
  ([KAFKA-20734](https://issues.apache.org/jira/browse/KAFKA-20734)), and then no
  client can read past that point. The other partitions keep working, and the log
  names the blocked partition and the admin command that frees it. In testing,
  all totals were right after running those commands. It did not happen in the
  three-broker run.
- Time windows and joins are not written yet.
- State lives in memory only, and a new owner reads all of it back.
- Not tested with large state, long runs, or brokers on separate machines.

Apache Kafka is a trademark of the Apache Software Foundation. This project is
not affiliated with it.
