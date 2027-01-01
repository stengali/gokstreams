package main

import (
	"fmt"
	"log"
	"sort"

	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

func byPartition(topic string) map[int32][]*kgo.Record {
	out := map[int32][]*kgo.Record{}
	read(topic, func(r *kgo.Record) { out[r.Partition] = append(out[r.Partition], r) })
	for _, rs := range out {
		sort.Slice(rs, func(i, j int) bool { return rs[i].Offset < rs[j].Offset })
	}
	return out
}

// checkJoin finds every pair by comparing all records of a key with each other.
func checkJoin(topic string) bool {
	left, right := byPartition(*in), byPartition(*in+"-right")
	want := map[string]string{}
	for p, ls := range left {
		byKey := map[string][]*kgo.Record{}
		for _, r := range right[p] {
			byKey[string(r.Key)] = append(byKey[string(r.Key)], r)
		}
		for _, l := range ls {
			for _, r := range byKey[string(l.Key)] {
				if d := l.Timestamp.Sub(r.Timestamp); d <= job.JoinWithin && -d <= job.JoinWithin {
					want[fmt.Sprintf("%d|%d|%d", p, l.Offset, r.Offset)] = fmt.Sprintf("%s,%s", l.Value, r.Value)
				}
			}
		}
	}
	return compare(topic, "pairs", want)
}

// checkTable replays both topics in time order. That order is only certain when
// all input was written before the workers started (-prefill).
func checkTable(topic string) bool {
	left, right := byPartition(*in), byPartition(*in+"-right")
	want := map[string]string{}
	for p, ls := range left {
		table, rs := map[string]string{}, right[p]
		for len(ls) > 0 {
			if len(rs) > 0 && rs[0].Timestamp.Before(ls[0].Timestamp) {
				table[string(rs[0].Key)] = string(rs[0].Value)
				rs = rs[1:]
				continue
			}
			want[fmt.Sprintf("%d|%d", p, ls[0].Offset)] = fmt.Sprintf("%s,%s", ls[0].Value, table[string(ls[0].Key)])
			ls = ls[1:]
		}
	}
	return compare(topic, "joined records", want)
}

// compare demands each wanted result exactly once and nothing else.
func compare(topic, what string, want map[string]string) bool {
	got := map[string]int{}
	wrong, twice, unknown, missing := 0, 0, 0, 0
	read(topic, func(r *kgo.Record) {
		k := string(r.Key)
		got[k]++
		switch w, ok := want[k]; {
		case !ok:
			unknown++
		case got[k] > 1:
			twice++
		case w != string(r.Value):
			wrong++
		}
	})
	for k := range want {
		if got[k] == 0 {
			missing++
		}
	}
	ok := wrong+twice+unknown+missing == 0 && len(want) > 0
	verdict := "PASS"
	if !ok {
		verdict = "FAIL"
	}
	log.Printf("%s %s: %d expected %s; wrong %d, repeated %d, unexpected %d, missing %d", verdict, topic, len(want), what, wrong, twice, unknown, missing)
	return ok
}
