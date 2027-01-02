package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// checkRegroup demands, per value, one result for every record with that value.
// All records of one value are equal, so their order cannot matter.
func checkRegroup(topic string) bool {
	totals := map[string]*sums{}
	want := map[string]string{}
	read(*in, func(r *kgo.Record) {
		k := "value-" + string(r.Value)
		if totals[k] == nil {
			totals[k] = &sums{}
		}
		var v int64
		fmt.Sscan(string(r.Value), &v)
		s := totals[k]
		*s = sums{s.n + 1, s.sum + v, s.h*31 + v}
		want[k+"|"+s.String()] = s.String()
	})
	return compareAs(topic, "totals", want, func(r *kgo.Record) string { return string(r.Key) + "|" + string(r.Value) })
}

// fillGlobal writes the table for the global job, with rows that are replaced,
// deleted, and taken back.
func fillGlobal() {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.TransactionalID(*in+"-table-feeder"), kgo.MetadataMinAge(100*time.Millisecond))
	must(err)
	defer cl.Close()
	for _, commit := range []bool{true, true, false} {
		must(cl.BeginTransaction())
		var failed kgo.FirstErrPromise
		for v := range 1000 {
			if rand.IntN(3) == 0 {
				continue
			}
			row := fmt.Appendf(nil, "row-%d", rand.IntN(1000000))
			if rand.IntN(10) == 0 {
				row = nil
			}
			cl.Produce(context.Background(), &kgo.Record{Topic: *in + "-table", Key: fmt.Appendf(nil, "value-%d", v), Value: row}, failed.Promise())
		}
		must(failed.Err())
		must(cl.EndTransaction(context.Background(), kgo.TransactionEndTry(commit)))
	}
}

func checkGlobal(topic string) bool {
	table, want := map[string]string{}, map[string]string{}
	read(*in+"-table", func(r *kgo.Record) { table[string(r.Key)] = string(r.Value) })
	read(*in, func(r *kgo.Record) {
		want[fmt.Sprintf("%d|%d", r.Partition, r.Offset)] = fmt.Sprintf("%s,%s", r.Value, table["value-"+string(r.Value)])
	})
	return compare(topic, "looked-up records", want)
}
