package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

func number(r *kgo.Record) int64 {
	v, err := strconv.ParseInt(string(r.Value), 10, 64)
	must(err)
	return v
}

// checkSessions keeps the sessions of each key in a plain list. The Java program
// does not report late records.
func checkSessions(topic string) bool {
	gap, grace := job.SessionGap.Milliseconds(), job.SessionGrace.Milliseconds()
	type session struct {
		start, end int64
		job.Pair
	}
	want := map[string]string{}
	late := 0
	for _, rs := range byPartition(*in) {
		clock := int64(0)
		open := map[string][]session{}
		closing := func(key string) {
			var still []session
			for _, s := range open[key] {
				if s.end+gap+grace < clock {
					want[fmt.Sprintf("%s|%d|%d", key, s.start, s.end)] = fmt.Sprintf("%d,%d", s.N, s.Sum)
				} else {
					still = append(still, s)
				}
			}
			open[key] = still
		}
		for _, r := range rs {
			at, key := r.Timestamp.UnixMilli(), string(r.Key)
			clock = max(clock, at)
			closing(key) // for other keys it can wait
			mine := session{at, at, job.Pair{N: 1, Sum: number(r)}}
			var rest []session
			for _, s := range open[key] {
				if s.end+gap < at || s.start-gap > at {
					rest = append(rest, s)
					continue
				}
				mine = session{min(mine.start, s.start), max(mine.end, s.end), job.Pair{N: mine.N + s.N, Sum: mine.Sum + s.Sum}}
			}
			if mine.end+gap+grace < clock {
				late++
				if !strings.HasSuffix(topic, "-java") {
					want[fmt.Sprintf("late|%d|%d", r.Partition, r.Offset)] = key
				}
				continue
			}
			open[key] = append(rest, mine)
		}
		for key := range open {
			closing(key)
		}
	}
	return compare(topic, fmt.Sprintf("results (%d late arrivals)", late), want)
}

// checkSliding adds up each window from the list of all records of its key. Java
// also has windows that end without a record; those are left out.
func checkSliding(topic string) bool {
	size, grace := job.SlidingSize.Milliseconds(), job.SlidingGrace.Milliseconds()
	java := strings.HasSuffix(topic, "-java")
	want := map[string]string{}
	late := 0
	for _, rs := range byPartition(*in) {
		clock := int64(0)
		byKey := map[string][]*kgo.Record{}
		ends := map[string]map[int64]bool{}
		closing := func(key string) {
			for end := range ends[key] {
				if end+grace >= clock {
					continue
				}
				p := job.Pair{}
				for _, r := range byKey[key] {
					if at := r.Timestamp.UnixMilli(); at <= end && at >= end-size {
						p.N++
						p.Sum += number(r)
					}
				}
				want[fmt.Sprintf("%s|%d", key, end)] = fmt.Sprintf("%d,%d", p.N, p.Sum)
				delete(ends[key], end)
			}
		}
		for _, r := range rs {
			at, key := r.Timestamp.UnixMilli(), string(r.Key)
			clock = max(clock, at)
			closing(key)
			if at+size+grace < clock {
				late++
				if !java {
					want[fmt.Sprintf("late|%d|%d", r.Partition, r.Offset)] = key
				}
				continue
			}
			byKey[key] = append(byKey[key], r)
			if ends[key] == nil {
				ends[key] = map[int64]bool{}
			}
			if at+grace >= clock {
				ends[key][at] = true
			}
		}
		for key := range ends {
			closing(key)
		}
	}
	return compare(topic, fmt.Sprintf("results (%d late arrivals)", late), want)
}

// checkTimers replays when each key went quiet, and wants one reminder for every
// record.
func checkTimers(topic string) bool {
	want := map[string]string{}
	nth := map[string]int{} // a key can go quiet twice at the same time, if a record is late
	for _, rs := range byPartition(*in) {
		set := map[string]int64{}
		for _, r := range rs {
			at := r.Timestamp.UnixMilli()
			for key, due := range set {
				if due <= at {
					name := fmt.Sprintf("%s|%d", key, due)
					nth[name]++
					want[fmt.Sprintf("%s#%d", name, nth[name])] = "quiet"
					delete(set, key)
				}
			}
			set[string(r.Key)] = at + job.QuietFor.Milliseconds()
			want[fmt.Sprintf("%d|%d#1", r.Partition, r.Offset)] = "reminder"
		}
	}
	got := map[string]int{}
	return compareAs(topic, "timers", want, func(r *kgo.Record) string {
		got[string(r.Key)]++
		return fmt.Sprintf("%s#%d", r.Key, got[string(r.Key)])
	})
}

// checkExpiring counts per key until it has been quiet. The n-th result of a key
// is compared with its n-th burst.
func checkExpiring(topic string) bool {
	want := map[string]string{}
	nth := map[string]int{}
	for _, rs := range byPartition(*in) {
		type burst struct {
			n   int
			due int64
		}
		open := map[string]burst{}
		clock := int64(0)
		for _, r := range rs {
			clock = max(clock, r.Timestamp.UnixMilli())
			for key, b := range open {
				if b.due <= clock {
					nth[key]++
					want[fmt.Sprintf("%s#%d", key, nth[key])] = strconv.Itoa(b.n)
					delete(open, key)
				}
			}
			key := string(r.Key)
			open[key] = burst{open[key].n + 1, clock + job.QuietFor.Milliseconds()}
		}
	}
	got := map[string]int{}
	return compareAs(topic, "expired counts", want, func(r *kgo.Record) string {
		got[string(r.Key)]++
		return fmt.Sprintf("%s#%d", r.Key, got[string(r.Key)])
	})
}
