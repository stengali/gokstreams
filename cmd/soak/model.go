package main

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The models work out from the input what each job has to report. They share no
// code with the library, and forget what cannot matter any more.

// A ledger holds results that are due but were not seen, and results that were
// seen but are not explained by the input read so far. Both are empty most of
// the time.
type ledger struct {
	Due    map[string][]cause
	Extra  map[string]extra
	Agreed int64 // results that were due and came
}

// cause is how far a job must have read for a result to be out: up to an offset
// of the left topic, the right one, or both; -1 is none.
type cause struct {
	Partition   int32
	Left, Right int64
}

type extra struct {
	N     int
	Round int64 // of looking for what is wrong
}

func newLedger() *ledger { return &ledger{Due: map[string][]cause{}, Extra: map[string]extra{}} }

func result(key, value string) string { return key + " = " + value }

func (l *ledger) expect(name string, c cause) {
	if x, ok := l.Extra[name]; ok {
		if x.N--; x.N == 0 {
			delete(l.Extra, name)
		} else {
			l.Extra[name] = x
		}
		l.Agreed++
		return
	}
	l.Due[name] = append(l.Due[name], c)
}

func (l *ledger) saw(name string, round int64) {
	if cs := l.Due[name]; len(cs) > 0 {
		if len(cs) == 1 {
			delete(l.Due, name)
		} else {
			l.Due[name] = cs[1:]
		}
		l.Agreed++
		return
	}
	l.Extra[name] = extra{l.Extra[name].N + 1, round}
}

// total is all there is to know about a key of the job totals.
type total struct {
	N, Sum, H int64
	Out       int64 // the last count that came out
	Control   int64 // the same, with the safety off
}

type rec struct {
	At, Offset, V int64
	Told          bool // of the job patterns: the match that begins here is out
}

// Models is everything the checker knows. It is saved as a whole.
type Models struct {
	Ledgers map[string]*ledger
	Totals  map[string]*total

	WindowClock map[int32]int64
	Windows     map[int32]map[int64]map[string]*job.Pair // by partition and start

	// By partition and key, left and right.
	Waiting   [2]map[int32]map[string][]rec
	JoinClock [2]map[int32]int64
	Late      map[string]bool // records that the job said came too late to join

	PatternClock map[int32]int64
	Events       map[int32]map[string][]rec
	Ends         map[int32]map[int64][]string // the keys to look at when the clock, less the grace, gets there

	swept [2]map[int32]int64
}

func newModels() *Models {
	m := &Models{Ledgers: map[string]*ledger{}, Totals: map[string]*total{}, WindowClock: map[int32]int64{}, Windows: map[int32]map[int64]map[string]*job.Pair{},
		Late: map[string]bool{}, PatternClock: map[int32]int64{}, Events: map[int32]map[string][]rec{}, Ends: map[int32]map[int64][]string{}}
	for i := range 2 {
		m.Waiting[i], m.JoinClock[i] = map[int32]map[string][]rec{}, map[int32]int64{}
	}
	for _, j := range jobs {
		m.Ledgers[j] = newLedger()
	}
	return m
}

func (m *Models) total(key string) *total {
	t := m.Totals[key]
	if t == nil {
		t = &total{}
		m.Totals[key] = t
	}
	return t
}

// input takes a record of one of the input topics.
func (m *Models) input(r *kgo.Record) error {
	v, err := strconv.ParseInt(string(r.Value), 10, 64)
	if err != nil {
		return err
	}
	x := rec{At: r.Timestamp.UnixMilli(), Offset: r.Offset, V: v}
	key, c := string(r.Key), cause{r.Partition, r.Offset, -1}
	if r.Topic == right {
		m.join(1, key, r.Partition, x)
		return nil
	}
	t := m.total(key)
	t.N, t.Sum, t.H = t.N+1, t.Sum+v, t.H*31+v
	m.Ledgers["totals"].expect(result(key, fmt.Sprintf("%d,%d,%d", t.N, t.Sum, t.H)), c)
	m.window(key, c, x)
	m.join(0, key, r.Partition, x)
	m.pattern(key, c, x)
	return nil
}

func (m *Models) window(key string, c cause, x rec) {
	size, every, grace := job.WindowSize.Milliseconds(), job.WindowEvery.Milliseconds(), job.WindowGrace.Milliseconds()
	l, p := m.Ledgers["windows"], c.Partition
	clock := max(m.WindowClock[p], x.At)
	m.WindowClock[p] = clock
	open := m.Windows[p]
	if open == nil {
		open = map[int64]map[string]*job.Pair{}
		m.Windows[p] = open
	}
	for start := x.At - x.At%every; start > x.At-size; start -= every {
		if start+size+grace <= clock {
			l.expect(result(fmt.Sprintf("late|%d|%d|%d", p, x.Offset, start), key), c)
			continue
		}
		if open[start] == nil {
			open[start] = map[string]*job.Pair{}
		}
		w := open[start][key]
		if w == nil {
			w = &job.Pair{}
			open[start][key] = w
		}
		w.N++
		w.Sum += x.V
	}
	for start, keys := range open {
		if start+size+grace <= clock {
			for k, w := range keys {
				l.expect(result(fmt.Sprintf("%s|%d", k, start), fmt.Sprintf("%d,%d", w.N, w.Sum)), c)
			}
			delete(open, start)
		}
	}
}

// joinKeep is far more than the writer ever shuffles records.
const joinKeep = 90_000

func lateName(side int, p int32, offset int64) string {
	return fmt.Sprintf("%d|%d|%d", side, p, offset)
}

func (m *Models) join(side int, key string, p int32, x rec) {
	other, within := 1-side, job.JoinWithin.Milliseconds()
	for _, o := range m.Waiting[other][p][key] {
		if d := x.At - o.At; d > within || -d > within {
			continue
		}
		l, r := x, o
		if side == 1 {
			l, r = o, x
		}
		if m.Late[lateName(0, p, l.Offset)] || m.Late[lateName(1, p, r.Offset)] {
			continue
		}
		m.Ledgers["join"].expect(result(fmt.Sprintf("%d|%d|%d", p, l.Offset, r.Offset), fmt.Sprintf("%d,%d", l.V, r.V)), cause{p, l.Offset, r.Offset})
	}
	add(m.Waiting[side], p, key, x)
	m.JoinClock[side][p] = max(m.JoinClock[side][p], x.At)
	m.forget(side, m.Waiting[side], p, m.JoinClock[other][p]-joinKeep)
}

// tooLate is the job saying that it could not join a record. Then none of its
// pairs are due. It is counted, and should be rare.
func (m *Models) tooLate(side int, p int32, offset int64) {
	m.Late[lateName(side, p, offset)] = true
	for name, cs := range m.Ledgers["join"].Due {
		if c := cs[0]; c.Partition == p && (side == 0 && c.Left == offset || side == 1 && c.Right == offset) {
			delete(m.Ledgers["join"].Due, name)
		}
	}
}

func add(to map[int32]map[string][]rec, p int32, key string, x rec) {
	if to[p] == nil {
		to[p] = map[string][]rec{}
	}
	to[p][key] = append(to[p][key], x)
}

// forget drops what happened before a time, looking once per ten seconds of
// record time.
func (m *Models) forget(which int, from map[int32]map[string][]rec, p int32, before int64) {
	if m.swept[which] == nil {
		m.swept[which] = map[int32]int64{}
	}
	if before < m.swept[which][p]+10_000 {
		return
	}
	m.swept[which][p] = before
	for k, rs := range from[p] {
		if rs = slices.DeleteFunc(rs, func(r rec) bool { return r.At < before }); len(rs) == 0 {
			delete(from[p], k)
		} else {
			from[p][k] = rs
		}
	}
}

// pattern judges each record once everything that can matter to it is there.
func (m *Models) pattern(key string, c cause, x rec) {
	within, grace := job.PatternWithin.Milliseconds(), job.PatternGrace.Milliseconds()
	l, p := m.Ledgers["patterns"], c.Partition
	before := m.PatternClock[p]
	clock := max(before, x.At)
	m.PatternClock[p] = clock
	if x.At < clock-grace {
		l.expect(result(fmt.Sprintf("late|%d|%d", p, x.Offset), key), c)
		return
	}
	add(m.Events, p, key, x)
	if m.Ends[p] == nil {
		m.Ends[p] = map[int64][]string{}
	}
	for _, t := range []int64{x.At, x.At + within} {
		m.Ends[p][t] = append(m.Ends[p][t], key)
	}
	if before == 0 {
		return
	}
	if x.At == before-grace { // that time has come already
		m.judge(key, c, x.At, within)
	}
	for t := before - grace + 1; t <= clock-grace; t++ {
		for _, key := range m.Ends[p][t] {
			m.judge(key, c, t, within)
		}
		delete(m.Ends[p], t)
	}
}

// judge looks at the records of a key up to now. A match is out as soon as it
// is complete; that something did not happen is only known at the end.
func (m *Models) judge(key string, c cause, now, within int64) {
	l, rs, n := m.Ledgers["patterns"], m.Events[c.Partition][key], 0
	slices.SortStableFunc(rs, func(a, b rec) int { return int(a.At - b.At) })
	known := rs[:len(rs):len(rs)]
	for len(known) > 0 && known[len(known)-1].At > now {
		known = known[:len(known)-1]
	}
	for i := range known {
		first := &known[i]
		end := first.At + within
		if !first.Told && job.Failed(first.V) {
			if got := theft(known[i:], end); got != nil {
				first.Told = true
				l.expect(result(matchName("theft", key, got), "found"), c)
			}
		}
		if end > now {
			continue
		}
		n++
		if job.Order(first.V) && !slices.ContainsFunc(known[i+1:], func(r rec) bool { return r.At < end && job.Payment(r.V) }) {
			l.expect(result(matchName("unpaid", key, known[i:i+1]), "found"), c)
		}
	}
	if n == len(rs) {
		delete(m.Events[c.Partition], key)
	} else if n > 0 {
		m.Events[c.Partition][key] = slices.Clone(rs[n:])
	}
}

// theft is three failed logins and the transfer after them, if there was one
// before the end and no good login in between.
func theft(rs []rec, end int64) []rec {
	taken := rs[:1:1]
	for _, r := range rs[1:] {
		switch {
		case r.At >= end || len(taken) == 3 && job.LoggedIn(r.V):
			return nil
		case len(taken) < 3 && job.Failed(r.V):
			taken = append(taken, r)
		case len(taken) == 3 && job.Transfer(r.V):
			return append(taken, r)
		}
	}
	return nil
}

func matchName(what, key string, rs []rec) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s|%s", what, key)
	for _, r := range rs {
		fmt.Fprintf(&b, "|%d:%d", r.At, r.V)
	}
	return b.String()
}
