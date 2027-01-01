# The long test

`cmd/chaos` breaks things for minutes on one machine. `cmd/soak` does it for
days on six:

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
until work went on, and memory and disk per machine and day.

## What it found

The first rehearsal found wrong totals. The cause was
[KAFKA-21349](https://issues.apache.org/jira/browse/KAFKA-21349), a mistake in
Kafka 4.4 that shows when a broker is back within seconds of a crash. Brokers now
stay away for 15 seconds here (`-back`). With `-back 0` the mistake can come back.

## Running it

On one computer, with Docker, an hour of the plan squeezed into 45 seconds:

    KAFKA_TGZ=kafka_2.13-4.4.0.tgz cmd/soak/deploy/rehearse.sh 40 45s
    docker exec soak-control cat /var/lib/soak/report.txt
    cmd/soak/deploy/rehearse.sh stop

On six rented machines at Amazon, **which costs money**: see `deploy/aws.sh`. So
far that script has only been run against an imitation of Amazon, never the real
one. On other machines, give each a directory `/opt/soak` as described in
`deploy/machine.sh` and run that.
