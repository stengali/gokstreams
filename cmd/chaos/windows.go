package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// checkWindows works out from the input, the slow and obvious way, which
// windows closed with what result and which records were late, and demands that
// the output holds each of those exactly once and nothing else. With finalOnly
// it ignores late reports, which the Java program does not send.
func checkWindows(topic string, finalOnly bool) bool {
	size, every, grace := job.WindowSize.Milliseconds(), job.WindowEvery.Milliseconds(), job.WindowGrace.Milliseconds()
	byPart := map[int32][]*kgo.Record{}
	read(*in, func(r *kgo.Record) { byPart[r.Partition] = append(byPart[r.Partition], r) })
	want := map[string]string{}
	late := 0
	for _, rs := range byPart {
		sort.Slice(rs, func(i, j int) bool { return rs[i].Offset < rs[j].Offset })
		clock := int64(0)
		open := map[string]*job.Pair{}
		for _, r := range rs {
			at := r.Timestamp.UnixMilli()
			clock = max(clock, at)
			v, err := strconv.ParseInt(string(r.Value), 10, 64)
			must(err)
			for start := at - at%every; start > at-size; start -= every {
				if start+size+grace <= clock {
					late++
					if !finalOnly {
						want[fmt.Sprintf("late|%d|%d|%d", r.Partition, r.Offset, start)] = string(r.Key)
					}
					continue
				}
				k := fmt.Sprintf("%s|%d", r.Key, start)
				if open[k] == nil {
					open[k] = &job.Pair{}
				}
				open[k].N++
				open[k].Sum += v
			}
		}
		for k, p := range open {
			start, _ := strconv.ParseInt(k[strings.LastIndex(k, "|")+1:], 10, 64)
			if start+size+grace <= clock {
				want[k] = fmt.Sprintf("%d,%d", p.N, p.Sum)
			}
		}
	}
	return compare(topic, fmt.Sprintf("results (%d late arrivals)", late), want)
}
