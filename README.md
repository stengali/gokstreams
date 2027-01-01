# gokstreams

[![Tests](https://github.com/stengali/gokstreams/actions/workflows/test.yml/badge.svg)](https://github.com/stengali/gokstreams/actions/workflows/test.yml)

Stateful processing of Apache Kafka topics in pure Go: running totals that
survive crashes, without a C library and without Java. Everything builds and is
tested with `CGO_ENABLED=0`. With cgo on, Pebble uses a little C of its own.

**Status: v0.1, an early preview. Do not use it for anything that matters yet.
Names and behaviour may still change.**

## Try it in five minutes

You need Docker and Go 1.26 or newer. Kafka is a place where programs leave
messages for each other, in named lists called topics. This program counts the
orders per item and keeps counting right when it is stopped or killed.

**1. Start a Kafka and make two topics,** one for the orders and one for the counts:

```sh
docker run -d --name try-kafka -p 9092:9092 apache/kafka:4.4.0
sleep 10
docker exec try-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders
docker exec try-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic order-counts
```

**2. Make the program.** In an empty directory, save this as `main.go`:

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// count is called for each order. Its key is the item, such as "coffee".
func count(c *gokstreams.Context, order *kgo.Record) error {
	n, _ := strconv.Atoi(string(c.Get("counts", order.Key)))
	total := strconv.Itoa(n + 1)
	c.Put("counts", order.Key, []byte(total))
	c.Emit("order-counts", order.Key, []byte(total))
	log.Printf("%s: %s", order.Key, total)
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	err := gokstreams.Run(ctx, gokstreams.Config{
		Brokers:  []string{"localhost:9092"},
		App:      "order-counter",
		Inputs:   []string{"orders"},
		Stores:   []string{"counts"}, // what it remembers, copied to Kafka
		StateDir: "state",            // and kept on this disk
		Process:  count,
		Logf:     log.Printf,
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

Then get the library and run it:

```sh
go mod init try
go get github.com/stengali/gokstreams@latest
go mod tidy
go build -o counter . && ./counter
```

**3. Send some orders,** from a second terminal:

```sh
send() { printf '%s:1\n' "$@" | docker exec -i try-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --reader-property parse.key=true --reader-property key.separator=:; }
send coffee tea coffee
```

The program prints `coffee: 1`, `tea: 1` and `coffee: 2`.

**4. Stop it** with Ctrl+C, run `send coffee` while it is down, and start it again
with `./counter`. It prints `coffee: 3`: it remembers the two from before, and has
not missed the one in between.

You can also kill it with `pkill -9 counter`. The count is still right, but Kafka
waits 45 seconds before it believes that a program is dead, so the next start
takes that long to go on. That time is a setting of Kafka, see
[How it is tested](#how-it-is-tested).

To clean up: `docker rm -f try-kafka`.

**Something to look at:** [examples/dashboard](examples/dashboard/main.go) counts invented
coffee orders and shows the totals live from StarRocks. A button kills workers, and
the same code runs beside it with transactions turned off.

![The dashboard after killing a worker](examples/dashboard/page.png)

Two add-ons are modules of their own, so that their many dependencies stay out of
programs that do not use them:

```sh
go get github.com/stengali/gokstreams/registry@latest # Avro, Protobuf and JSON with a schema registry
go get github.com/stengali/gokstreams/iceberg@latest  # results into Apache Iceberg tables
```

## What it does today

You write one function that handles one record. It can read and change saved
state, and emit results. The library looks after the rest:

- The Kafka broker shares the partitions out among the running members (the
  "streams" group protocol, KIP-1071, so it needs Kafka 4.2 or newer).
- Every state change is also written to a compacted Kafka topic. When a member
  dies, another one rebuilds the state from there.
- State is kept on local disk (in [Pebble](https://github.com/cockroachdb/pebble)),
  so it can be larger than memory, and a restarted worker reads back only what it
  missed. The disk is just a copy: losing it costs time, not data.
- Results, state changes and the input position are saved in one Kafka
  transaction, so either all of them count or none do.

`gokstreams.Run(ctx, config)` can be a program of its own
([cmd/worker](cmd/worker)) or one goroutine inside your service
([examples/inside-service](examples/inside-service)). The processing code is the
same in both.

## How it works

```mermaid
flowchart LR
    In[(Input topic)] --> You[Your function]
    You <--> State[State on local disk]
    subgraph T["One transaction: all or nothing"]
        Out[(Results)]
        Log[(Copy of the state)]
        Pos[(How far we have read)]
    end
    You --> Out
    State --> Log
    You --> Pos
```

What happens when a worker dies in the middle:

```mermaid
sequenceDiagram
    participant A as Worker A
    participant K as Kafka
    participant B as Worker B
    A->>K: results, state and position up to record 100, commit
    A->>K: results for 101 to 120, no commit yet
    Note over A: dies
    K->>K: cancels the unfinished transaction
    K->>B: partition is yours now
    B->>K: reads back the state as of record 100
    B->>K: processes 101 onwards, each counted once
```

The same code, in two places:

```mermaid
flowchart TB
    subgraph S["Inside your service"]
        direction LR
        H[HTTP handlers] --- R1[gokstreams.Run]
    end
    subgraph W["As separate workers"]
        direction LR
        W1[Worker 1] ~~~ W2[Worker 2] ~~~ W3[Worker 3]
    end
    K[(Kafka shares out the partitions)] --> R1
    K --> W1
    K --> W2
    K --> W3
```

## Sketches: small, approximate answers

The [sketch](sketch) package answers questions that would otherwise need every
record kept. The algorithms are those of
[Apache DataSketches](https://github.com/apache/datasketches-go); this library
adds saving, recovery and exactly-once counting.

| Question | Use | Size per key |
| --- | --- | --- |
| How many different users? | `NewDistinct` (HyperLogLog) | about 2 KB |
| How often this item? | `NewCountMin` | 64 KB for 4 x 2048 |
| Which items most? | `NewTop` | depends on the items |
| What is the median, the 99% value? | `NewQuantiles` (KLL) | a few KB |

```go
var visitors = sketch.NewDistinct("visitors", 12)

func process(c *gokstreams.Context, r *kgo.Record) error {
	seen, err := visitors.Get(c, pageOf(r))
	if err != nil {
		return err
	}
	return seen.Add(r.Key)
}
```

State is written once per commit, in 512-byte pages, and only pages that changed.
One 64 KB Count-Min sketch fed about 440 records a second wrote about 30 KB a second
this way.

## Time windows and joins

`Windowed` keeps one object per key and time window, with fixed or overlapping
windows, a grace period for records that arrive late, and a callback that gets
each window's final value exactly once. It works with the sketches too: different
users per page per five minutes, for instance.

```go
perMinute := &gokstreams.Windowed[*sketch.Distinct]{
	Object: sketch.NewDistinct("visitors", 12),
	Size:   time.Minute,
	Grace:  10 * time.Second,
	Closed: func(c *gokstreams.Context, page []byte, w gokstreams.Window, v *sketch.Distinct) error {
		n, err := v.Estimate()
		c.Emit("visitors-per-minute", page, fmt.Appendf(nil, "%v %.0f", w.Start, n))
		return err
	},
}
```

`Sessions` keeps one object per burst of activity, such as a visit to a web site,
and joins two sessions when a late record closes the gap between them. `Sliding`
looks back from every record, as in "payments in the last ten minutes, at each
payment".

`Timers` call you back at a set time, by the time in the records or, from
`Config.Tick`, by the clock on the wall. They are saved like other state and go
off exactly once: a reminder, or "this sensor has gone quiet".

`JoinStreams` pairs records of two topics that happened close together. With
`Unmatched` set it also reports each record that found no partner, once none can
come any more: left and outer joins.
`JoinTables` keeps the join of two tables up to date, and `JoinForeign` does so where
a row of one names a row of the other, such as orders and their customers.
`JoinTable` looks each record up in a table kept by another topic. Inputs are
read in order of record time as far as they are already written.

`Expiring` is a store whose values go away by themselves when they have not been
written for a while.

## Calls to other services

`Async` asks a database or another service without holding up the records behind.
Many calls run side by side; their answers are dealt with in the order of the
records, and count once even after a crash:

```go
gokstreams.Async(c, r, func(ctx context.Context) (Score, error) {
	return risk.Score(ctx, r.Value)
}, func(c *gokstreams.Context, s Score, err error) error {
	c.Emit("scored", r.Key, s.Bytes())
	return err
})
```

## Changing a program

Kafka does not let a running program change its inputs, stores or steps. Give the new
version another `App` and set `TakeOver` to the old one: when the old one has
stopped, the new one begins with its state, its position, and the records that
were on their way between steps. A crash in the middle does no harm.

## Regrouping, and tables that every worker has

State is kept per key of the input. To total by something else, `Regroup` sends
each record on under a new key, and the records of one new key meet in one place:

```go
Process: func(c *gokstreams.Context, r *kgo.Record) error {
	c.Regroup("by-page", pageOf(r), r.Value)
	return nil
},
Regroup: map[string]gokstreams.Processor{"by-page": countPage},
```

They travel through a Kafka topic that the library creates and empties. `Global`
names small topics that every process holds in memory as a whole, such as a list
of shops, so that any record can be looked up in them.

There are examples in [example_test.go](example_test.go).

## Asking for the current state

With `gokstreams.New(config)` instead of `Run`, other parts of your program can
look at the state while it is being kept:

```go
err := app.View(key, func(v *gokstreams.View) (err error) {
	n, err = v.Get("counts", key)
	return err
})
```

They see what has been committed, never anything that may still be taken back.
Each process has part of the keys; if another one has this key, the error says at
which address, so that your handler can pass the question on. Open windows,
sessions and sketches can be looked at too.
[examples/inside-service](examples/inside-service) does this over HTTP.

## Messages and state with types

`Typed` decodes each record before your function gets it, and `Table` is a store
with values of one type. Both use a `Codec`: `JSON` is included, and the module
[registry](registry) has Avro, Protobuf and JSON with a Confluent compatible schema
registry, tested with Apicurio Registry 3.4.

```go
orders := gokstreams.JSON[Order]()
Process: gokstreams.Typed(orders, func(c *gokstreams.Context, r *kgo.Record, o Order) error {
```

## Patterns of events

The package [pattern](pattern) finds sequences per key: three failed logins and then a
transfer within five minutes, or an order with no payment within an hour. Steps can
repeat, be optional, or forbid an event in between, and records may arrive out of
order.

```go
Steps: []pattern.Step[event]{
	{Name: "failed", Where: is("failed"), Min: 3},
	{Name: "transfer", Where: is("transfer"), Without: is("login")},
},
Within: 5 * time.Minute,
```

On 372 random patterns it was compared with Flink CEP: 322 give the same matches, and
[the differences](compare/flink/README.md) in the other 50 are explained. It passes
the crash test with these two examples.

## Results in Apache Iceberg

The module [iceberg](iceberg) copies a topic into an Iceberg table with the
official Go library. It can add every record as a row, or keep only the newest row
of each key. The position in the topic is saved in the table, in the same commit as
the rows, so nothing is missing or there twice after a crash.

Its crash test (`iceberg/cmd/crash`) kills and freezes workers in the middle of
commits. In the last run of 85,200 records every row was right, and Iceberg's own
Java reader saw the same rows. A copy that saves its position in Kafka instead failed
that test with 331 rows doubled. That was with a SQL catalog and files on local disk.

It also passes with a REST catalog and S3-style storage (Iceberg's own REST test
server and SeaweedFS): 182,100 records while workers were killed 23 times and
frozen 13 times, and while the storage and the catalog stopped answering for 8
seconds twice each. Not yet tested with Amazon S3 itself or a cloud catalog.

## Testing your own code

`NewTester` runs the same processing without Kafka, in a unit test:

```go
tt, err := gokstreams.NewTester(config, 1)
err = tt.Send(&kgo.Record{Topic: "orders", Key: []byte("ann"), Value: []byte("3")})
results := tt.Read("order-counts")
err = tt.Restart() // forget everything but what Kafka would have
```

## Running it

- **Records that cannot be processed** go to `Config.DeadLetter`, if you set it. What
  the failed attempt had already changed or sent is undone first.
- **Quick takeover:** with `Config.Standbys` set to 1, each partition's state is also
  kept up to date on one other process. With 3 million keys, a worker that took
  over from a killed one was ready 8 milliseconds after Kafka gave it the
  partitions; reading everything back had taken 14 seconds.
- **Metrics:** `app.Stats()`, or the [metrics](metrics) package for Prometheus.
- **Tracing, TLS, logins:** `Config.Client` takes options of the
  [franz-go](https://github.com/twmb/franz-go) Kafka client. With its OpenTelemetry
  plugin, results carry on the trace of the record they came from
  ([examples/tracing](examples/tracing)).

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

**A longer run with more data:** ten minutes, 7 million records, 1.9 million
keys, three brokers, two groups of three workers that were killed, frozen,
stopped and crashed 249 and 264 times. Every total of the exactly-once group was
right. In the group without transactions, 55,949 were wrong.

Speed and memory, on one machine with 4 cores that also ran the three brokers,
with 3 million keys, every result and state change copied to all brokers:

| | |
| --- | --- |
| Three workers together | about 110,000 records a second, steady for a minute |
| Memory per worker, 2 of 6 partitions each | up to about 190 MB |
| One worker starts with all 6 partitions, local state there | ready in 0.3 seconds |
| The same with an empty disk, reading 7.8 million changes back | ready in 5 seconds |

To that comes the time until Kafka notices that a worker died: 6 seconds with the
settings below, 45 seconds by default.

Smaller runs, all with every total right:

- **Three brokers, killing those too:** two groups, 40,400 records, each broker
  killed with `kill -9` and restarted once, on top of the worker kills.
- **Inside a service:** two groups of three processes, two members each, in the
  same process as an HTTP server, 44,000 records. No HTTP request failed.
- **Sketches:** two groups on three brokers, 28 kills, freezes, stops and
  crashes. The HyperLogLog and Count-Min state was identical, bit for bit, to one
  built without any crash. The top list and the quantiles had counted every record
  once. The group without transactions failed the same check.
- **Windows, joins:** two groups each on three brokers, compared with a slow and
  obvious recount, and with Java Kafka Streams on the same input.

  | | Results expected | Worker kills, freezes, stops, crashes | Java agrees |
  | --- | --- | --- | --- |
  | Overlapping windows | 7,437 windows, 2,356 late arrivals | 25 | yes, on all windows |
  | Join of two streams | 241,777 pairs | 22 | yes, on all pairs |
  | Sessions | 18,957 sessions, 385 late arrivals | 12 | on 18,871; see below |
  | Sliding windows | 5,935 windows, 79 late arrivals | 13 | on 5,932; see below |
  | Timers, both kinds | 13,199 | 15 | not run |
  | Outer join of two streams | 4,883 pairs, 17,463 without a partner | 27 | on the pairs; see below |
  | Join with a table | 15,228 records | 16 | not run |
  | Join of two tables, last result per key | 2,963 rows | 23 | not run |
  | The same by foreign key, while a new version takes over | 1,498 rows | 13 | not run |
  | Values that expire | 12,346 | 19 | not run |
  | Totals after an `Async` call per record | 38,800 | 20 | not run |
  | Totals, while a new version takes over | 20,800 | 14 | not run |
  | Patterns of events | 10,897 matches, 2,202 late arrivals | 16 | see [Flink](compare/flink/README.md) |

  The sessions that differ all come from records that arrive after a session has
  closed but would still have touched it. Java reopens the closed session and
  reports it a second time, longer; this library leaves it closed and starts a new
  one. In 3 sliding windows Java left out a record that is within the window, but
  had arrived after the earlier window ending at that record had closed.

  In the outer join, Java reported 872 records both in a pair and as having no
  partner. All 872 arrived more than the join's time span behind the newest
  record, and their partner came later still. Java gives up on such a record at
  once; this library waits for the grace period first.

- **Asking for totals over HTTP**, from random workers while they were killed,
  frozen and stopped 16 times: in 5,284 answers no total ever went back, and at
  the end all 3,000 were right.
- **Standby copies:** two runs with 10 and 14 kills and so on, where every new
  worker started with an empty disk. With copies, half of all takeovers had nothing
  to read back; without them, half had to read 830 changes or more.
- **Bad records:** 96 among 18,000, each found out only after it had changed a
  total. With 9 kills and so on, all totals were right without them, and each was
  put aside exactly once.
- **Regrouping:** two groups, 44,800 records regrouped and totalled, 30 kills,
  freezes, stops and crashes. The group without transactions failed.
- **Global table:** 10,800 records looked up, 9 kills and so on. Same verdicts.
- **One broker, killed mid-run:** see the first known problem below.

    go build -o bin/ ./cmd/...
    ./bin/chaos run        # needs a Kafka 4.2+ broker on localhost:9092

To see workers declared dead within seconds, set
`group.streams.min.session.timeout.ms=3000` and
`group.streams.session.timeout.ms=6000` on the broker. A worker killed in the middle
of a transaction also holds up its successor until Kafka cancels that transaction:
after `Config.TxnTimeout`, and then up to 10 seconds more, unless the broker has
`transaction.abort.timed.out.transaction.cleanup.interval.ms=1000`.

## Known problems and missing parts

What is planned, and what is not, is in the [roadmap](ROADMAP.md).

- **Killing a lone broker can leave partitions stuck, and the library cannot fix
  that by itself.** Kafka 4.4 can forget to write the end marker of a
  transaction while it restarts
  ([KAFKA-20734](https://issues.apache.org/jira/browse/KAFKA-20734)), and then no
  client can read past that point. The other partitions keep working, and the log
  names the blocked partition and the admin command that frees it. In testing,
  all totals were right after running those commands. It did not happen in the
  three-broker run.
- **A broker that crashes and is back within seconds can make Kafka break its
  promise.** It can then commit one part of a transaction and abort the rest
  ([KAFKA-21349](https://issues.apache.org/jira/browse/KAFKA-21349)). The fix is
  not in 4.4; it is in the code of what will be 4.5. We met it once in a 30-minute
  run on three brokers: the state of one partition was kept, its input position
  and results were not, so the same input was counted twice. Clients cannot
  prevent this. Until you run a Kafka with the fix, let a broker that crashed stay
  away for 15 seconds, so that the others take over first. With systemd that is
  `RestartSec=15`. A normal restart does not have this problem.
- Windows close when newer records arrive. In a partition that goes quiet, the
  last windows stay open.
- Without standby copies, a worker that takes over a partition it has no local copy
  of reads all of its state back from Kafka first.
- While a worker is gone and until Kafka notices, nobody can tell the state of its
  keys.
- A global table is held in memory and read from the start each time.
- Not tested with state of many gigabytes, for days, or with brokers on separate
  machines. The means to do that are ready: [cmd/soak](cmd/soak).

Apache Kafka is a trademark of the Apache Software Foundation. This project is
not affiliated with it.

## Licence

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE). The libraries it
depends on are under the Apache 2.0, BSD and MIT licences.
