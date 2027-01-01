package main

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// checkLetters wants the totals of all good records, and every bad record once
// in the topic for those.
func checkLetters(topic string) bool {
	want, dead := map[string]string{}, map[string]string{}
	now := map[string]sums{}
	for _, rs := range byPartition(*in) {
		for _, r := range rs {
			v := number(r)
			if v < 5 {
				dead[fmt.Sprintf("%d|%d", r.Partition, r.Offset)] = string(r.Value)
				continue
			}
			s := now[string(r.Key)]
			s = sums{s.n + 1, s.sum + v, s.h*31 + v}
			now[string(r.Key)] = s
			want[string(r.Key)+"|"+s.String()] = s.String()
		}
	}
	ok := compareAs(topic, "totals", want, func(r *kgo.Record) string { return string(r.Key) + "|" + string(r.Value) })
	return compareAs(topic+"-dead", "bad records", dead, func(r *kgo.Record) string {
		h := map[string]string{}
		for _, x := range r.Headers {
			h[x.Key] = string(x.Value)
		}
		return h["__streams.errors.partition"] + "|" + h["__streams.errors.offset"]
	}) && ok
}
