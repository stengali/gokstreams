package main

import (
	"fmt"
	"slices"

	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// checkPatterns puts the records of each key in order and looks for the two
// patterns with loops.
func checkPatterns(topic string) bool {
	within, grace := job.PatternWithin.Milliseconds(), job.PatternGrace.Milliseconds()
	want := map[string]string{}
	nth := map[string]int{} // two records of a key can have the same time and number
	add := func(what string, rs ...*kgo.Record) {
		name := fmt.Sprintf("%s|%s", what, rs[0].Key)
		for _, r := range rs {
			name += fmt.Sprintf("|%d:%d", r.Timestamp.UnixMilli(), number(r))
		}
		nth[name]++
		want[fmt.Sprintf("%s#%d", name, nth[name])] = "found"
	}
	late := 0
	for _, rs := range byPartition(*in) {
		clock := int64(0)
		byKey := map[string][]*kgo.Record{}
		for _, r := range rs {
			at := r.Timestamp.UnixMilli()
			clock = max(clock, at)
			if at < clock-grace {
				late++
				want[fmt.Sprintf("late|%d|%d#1", r.Partition, r.Offset)] = string(r.Key)
				continue
			}
			byKey[string(r.Key)] = append(byKey[string(r.Key)], r)
		}
		ready := clock - grace
		for _, rs := range byKey {
			slices.SortStableFunc(rs, func(a, b *kgo.Record) int { return a.Timestamp.Compare(b.Timestamp) })
			for i, first := range rs {
				end := first.Timestamp.UnixMilli() + within
				if job.Failed(number(first)) {
					taken := []*kgo.Record{first}
					for _, r := range rs[i+1:] {
						at, v := r.Timestamp.UnixMilli(), number(r)
						if at >= end || at > ready || len(taken) == 3 && job.LoggedIn(v) {
							break
						}
						if len(taken) < 3 && job.Failed(v) {
							taken = append(taken, r)
						} else if len(taken) == 3 && job.Transfer(v) {
							add("theft", append(taken, r)...)
							break
						}
					}
				}
				if job.Order(number(first)) && end <= ready {
					paid := false
					for _, r := range rs[i+1:] {
						paid = paid || r.Timestamp.UnixMilli() < end && job.Payment(number(r))
					}
					if !paid {
						add("unpaid", first)
					}
				}
			}
		}
	}
	got := map[string]int{}
	return compareAs(topic, fmt.Sprintf("matches (%d late arrivals)", late), want, func(r *kgo.Record) string {
		got[string(r.Key)]++
		return fmt.Sprintf("%s#%d", r.Key, got[string(r.Key)])
	})
}
