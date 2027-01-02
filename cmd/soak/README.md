# The long test

`cmd/chaos` breaks things for minutes on one machine. `cmd/soak` does it for
days on six (or four, with one for all but Kafka):

- three machines run Kafka
- two run the workers of four jobs: totals, windows, a join and patterns of
  events, and of a fifth that has its safety off and must make mistakes
- one writes the input and checks

Things break by the clock, so the machines need no connection other than to
Kafka. In every 24 hours, 18 are rough: a worker is killed, frozen or stopped
every few minutes; every hour a Kafka machine is killed, restarted, rebooted or
cut off from one other or from all; worker machines are rebooted, and one loses
its disk. At noon all jobs move to a new version of themselves with
`Config.TakeOver`. The last six hours are quiet, to see leaks.

## How it checks

The checker follows the input and works out, with code of its own, what every
job must report. It compares that with the results as they come and forgets what
has been settled, so it needs little memory however long the test is.

It does not guess how long a result may take. A job saves its position in the
same transaction as its results. So when a job says it is past a record, and the
checker has read the results that were in Kafka at that moment, a result that is
still due is missing. The other way round, a result is wrong if the checker has
read all input there was when the result was seen, and nothing explains it.

The checker saves itself, and goes on from there if it is stopped.

`report.txt` has the verdict so far, what broke and how often, how long it took
until work went on, and memory and disk per machine and day. It also says how
much of the planned input came in and how long the writer's transactions take.
Less than half of the plan counts as a problem: with little to do, a right count
proves little. So does work that stands still, already while it does.

## What it found

The first rehearsal found wrong totals. The cause was
[KAFKA-21349](https://issues.apache.org/jira/browse/KAFKA-21349), a mistake in
Kafka 4.4 that shows when a broker is back within seconds of a crash. Brokers now
stay away for 15 seconds here (`-back`). With `-back 0` the mistake can come back.

Two rehearsals then passed: 38 hours of 45 seconds on six containers, and 17 on
four (`FOUR=1`). Work went on at most 23 seconds after a fault. About 9 of those
are the time Kafka needs to notice that a broker is dead.

The first hours on real machines began with a find too, though not a wrong
result: after half an hour only a fortieth of the planned input came in. Kafka
refuses the first records of a transaction while the one before is being wound
up, and the client then waited up to 5 seconds before it tried again. A writer
that was behind began each transaction right after the last, so it met this every
time and stayed slow. The library had the same weakness, and both now wait a
tenth of a second. With a Kafka set to refuse like that at once, a worker without
the change finished nothing in 50 seconds, and with it kept up.

## Running it

On one computer, with Docker, an hour of the plan squeezed into 45 seconds:

    KAFKA_TGZ=kafka_2.13-4.4.0.tgz cmd/soak/deploy/rehearse.sh 40 45s
    docker exec soak-control cat /var/lib/soak/report.txt
    cmd/soak/deploy/rehearse.sh stop

On rented machines, **which costs money** unless a free trial pays:

- `deploy/google.sh` uses four machines at Google Cloud, which is what fits into
  its free trial. Three run Kafka in three data centres, one does the rest.
- `deploy/aws.sh` uses six machines at Amazon.

Each says at its top what it makes, and both make sure that the machines are
deleted at the end even if nobody looks. `aws.sh` has only been
run against an imitation of Amazon.

On other machines, give each a directory `/opt/soak` as described in
`deploy/machine.sh` and run that.
