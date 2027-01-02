package main

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// totalsRun reads n records, and results that change turned into something else.
func totalsRun(t *testing.T, change func(i int, results []string) []string) *checker {
	c := newChecker()
	var results []string
	var sum, h int64
	for i := range 100 {
		v := int64(i * 7 % 50)
		sum, h = sum+v, h*31+v
		results = append(results, fmt.Sprintf("%d,%d,%d", i+1, sum, h))
	}
	results = change(0, results)
	for o, v := range results { // the results are read before the input here
		c.take(&kgo.Record{Topic: out("totals"), Offset: int64(o), Key: []byte("k"), Value: []byte(v)})
	}
	for i := range 100 {
		c.take(&kgo.Record{Topic: left, Offset: int64(i), Key: []byte("k"), Value: fmt.Append(nil, i*7%50), Timestamp: time.UnixMilli(1_700_000_000_000)})
		if i == 50 { // as if the checker were stopped and started
			var b bytes.Buffer
			if err := gob.NewEncoder(&b).Encode(c); err != nil {
				t.Fatal(err)
			}
			c = newChecker()
			if err := gob.NewDecoder(&b).Decode(c); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The job says it is done with 99 of the 100.
	l := &look{round: 1, done: map[string]map[string]map[int32]int64{"totals": {left: {0: 99}}}, ends: map[string]map[int32]int64{out("totals"): {0: int64(len(results))}, left: {0: 100}}}
	if !c.hasRead(l, out("totals"), left) {
		t.Fatal("has read everything, and does not know it")
	}
	c.missing(l, "totals")
	c.wrong(l, "totals")
	return c
}

func TestChecker(t *testing.T) {
	for _, x := range []struct {
		name                     string
		change                   func(int, []string) []string
		missing, wrong, unsorted int64
	}{
		{"right", func(_ int, r []string) []string { return r }, 0, 0, 0},
		{"last one not out yet", func(_ int, r []string) []string { return r[:99] }, 0, 0, 0},
		{"one missing", func(_ int, r []string) []string { return append(r[:40:40], r[41:]...) }, 1, 0, 1},
		{"one twice", func(_ int, r []string) []string { return append(r[:41:41], r[40:]...) }, 0, 1, 1},
		{"one different", func(_ int, r []string) []string { r[40] = "41,0,0"; return r }, 1, 1, 0},
		{"two swapped", func(_ int, r []string) []string { r[40], r[41] = r[41], r[40]; return r }, 0, 0, 3},
	} {
		c := totalsRun(t, x.change)
		if c.Missing["totals"] != x.missing || c.Wrong["totals"] != x.wrong || c.Unsorted != x.unsorted {
			t.Errorf("%s: missing %d, wrong %d, unsorted %d", x.name, c.Missing["totals"], c.Wrong["totals"], c.Unsorted)
		}
	}
}

// In a week every kind of fault must hit every Kafka machine, one machine at a
// time, and never in the quiet hours.
func TestPlan(t *testing.T) {
	seen := map[string]int{}
	for h := range 7 * 24 {
		m, what := kafkaFault(h)
		if quiet(h) != (m < 0) {
			t.Errorf("hour %d: %d %s", h, m, what)
		}
		seen[fmt.Sprint(m, what)]++
		if m, what := workerFault(h); what != "" {
			seen[fmt.Sprint("worker", m, what)]++
		}
	}
	for m := range 3 {
		for _, what := range []string{"kill", "cut", "restart", "alone", "reboot"} {
			if seen[fmt.Sprint(m, what)] == 0 {
				t.Errorf("Kafka machine %d never gets %s", m, what)
			}
		}
	}
	for m := range *machines {
		for _, what := range []string{"wipe", "reboot"} {
			if seen[fmt.Sprint("worker", m, what)] == 0 {
				t.Errorf("worker machine %d never gets %s", m, what)
			}
		}
	}
}

// A test that gets hardly any input must not look fine.
func TestSlow(t *testing.T) {
	*start = time.Now().Add(-5*time.Hour - 30*time.Minute).Unix()
	defer func() { *start = 0 }()
	perHour := planned(at(1))
	for _, x := range []struct {
		name     string
		hours    []int64 // thousandths of the plan
		problems int
	}{
		{"all there", []int64{1000, 950, 980, 1000, 990}, 0},
		{"an hour with trouble, over now", []int64{1000, 300, 980, 1000, 990}, 0},
		{"stopped", []int64{1000, 1000, 1000, 1000, 0}, 1},
		{"slow for long", []int64{700, 30, 30, 30, 30}, 2},
	} {
		c := newChecker()
		for h, n := range x.hours {
			c.Hourly[h] = perHour * n / 1000
			c.Records += c.Hourly[h]
		}
		if ps := c.problems(time.Now()); len(ps) != x.problems {
			t.Errorf("%s: %q", x.name, ps)
		}
	}
}

// Work that stands still is a problem while it does, not only once it goes on.
func TestStuck(t *testing.T) {
	c, now := newChecker(), time.Now()
	look := func(after time.Duration, done int64) {
		c.stalls(&look{at: now.Add(after), done: map[string]map[string]map[int32]int64{"totals": {left: {0: done}}}, ends: map[string]map[int32]int64{left: {0: 100}}})
	}
	look(0, 10)
	look(*recover_/2, 10)
	if len(c.Stuck) != 0 {
		t.Errorf("too early: %q", c.Stuck)
	}
	look(*recover_+time.Minute, 10)
	if len(c.Stuck) != 1 || len(c.Stalls) != 0 {
		t.Errorf("not noticed: %q, %q", c.Stuck, c.Stalls)
	}
	look(*recover_+2*time.Minute, 20)
	if len(c.Stuck) != 0 || len(c.Stalls) != 1 {
		t.Errorf("not over: %q, %q", c.Stuck, c.Stalls)
	}
}
