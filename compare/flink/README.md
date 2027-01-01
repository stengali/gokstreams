# Event patterns compared with Flink CEP

`Patterns.java` runs random patterns from `pattern/pattern_test.go` through Flink CEP
2.4.0 and writes down what it finds. `go test ./pattern` compares that with what the
package `pattern` finds, without needing Flink.

Of the 372 saved patterns 322 give exactly the same matches. The other 50 all use one
of the following, where Flink does something else than the rules of `Pattern` say. A
second test tries all possible sequences against those rules, for these patterns too.

- **Without or Absent after a step with several events.** Flink's `notFollowedBy`
  also looks between the events of the step before it, though not always. Here it
  begins after the last event of that step.
- **Greedy steps** that are full, or broken off because their events had to be
  adjacent. Flink still refuses to go on with an event that would have fitted them.
- **Overlap** other than `All`, with optional steps. Of several matches with the same
  start Flink picks another one.

New patterns:

```sh
GOKSTREAMS_NEW_PATTERNS=/tmp/in.jsonl go test -count=1 -run TestFlink ./pattern
cd compare/flink
mvn -q compile dependency:build-classpath -Dmdep.outputFile=/tmp/classpath
java --add-opens=java.base/java.util=ALL-UNNAMED -cp target/classes:$(cat /tmp/classpath) Patterns /tmp/in.jsonl /tmp/out.jsonl
gzip -9nc /tmp/out.jsonl > ../../pattern/testdata/flink.jsonl.gz
```
