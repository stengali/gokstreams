package gokstreams

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func ms(n int64) time.Time { return time.UnixMilli(n).UTC() }

// Timers set, moved and cancelled at random go off in order, once, and survive
// being interrupted.
func TestTimers(t *testing.T) {
	dir := t.TempDir()
	b := newBench(t, dir)
	rng := rand.New(rand.NewPCG(3, 4))
	set := map[string]int64{}
	var got []string
	tm := &Timers{Store: "s", Fire: func(c *Context, key []byte, at time.Time) error {
		got = append(got, fmt.Sprintf("%013d %s", at.UnixMilli(), key))
		return nil
	}}
	fired, now := 0, int64(1000)
	for round := range 2000 {
		for range rng.IntN(4) {
			k := fmt.Sprint("key-", rng.IntN(30))
			if rng.IntN(4) == 0 {
				tm.Cancel(b.c, []byte(k))
				delete(set, k)
			} else {
				at := now + rng.Int64N(500) - 20
				tm.Set(b.c, []byte(k), ms(at))
				set[k] = at
			}
		}
		now += rng.Int64N(40)
		var want []string
		for k, at := range set {
			if at <= now {
				want = append(want, fmt.Sprintf("%013d %s", at, k))
				delete(set, k)
			}
		}
		slices.Sort(want)
		got = nil
		b.check(tm.Advance(b.c, ms(now)))
		if !slices.Equal(got, want) {
			t.Fatalf("round %d at %d: got %v, want %v", round, now, got, want)
		}
		fired += len(got)
		if rng.IntN(3) == 0 {
			b.commit(0)
			if rng.IntN(5) == 0 {
				b.s.d.close()
				b.open()
			}
		}
	}
	if fired < 1000 {
		t.Fatalf("only %d timers went off", fired)
	}
}

type event struct {
	key    string
	at     int64
	offset int64
}

func events(rng *rand.Rand, n int) []event {
	var out []event
	now := int64(10_000)
	for i := range n {
		now += rng.Int64N(60)
		out = append(out, event{fmt.Sprint("key-", rng.IntN(5)), max(0, now-rng.Int64N(300)*rng.Int64N(2)), int64(i)})
	}
	return out
}

func (b *bench) each(rng *rand.Rand, es []event, fn func(*kgo.Record) error) {
	for _, e := range es {
		b.check(fn(&kgo.Record{Topic: "in", Key: []byte(e.key), Timestamp: ms(e.at), Offset: e.offset, Value: fmt.Append(nil, e.offset)}))
		if rng.IntN(20) == 0 {
			b.commit(0)
			if rng.IntN(5) == 0 {
				b.s.d.close()
				b.open()
			}
		}
	}
}

// Compares with a list of sessions that is searched from end to end each time.
func TestSessions(t *testing.T) {
	const gap, grace = 120, 150
	rng := rand.New(rand.NewPCG(5, 6))
	es := events(rng, 5000)
	type session struct {
		key        string
		start, end int64
		offsets    []string
	}
	show := func(s session) string {
		slices.Sort(s.offsets)
		return fmt.Sprintf("%s %d-%d %s", s.key, s.start, s.end, strings.Join(s.offsets, " "))
	}
	var open []session
	var want []string
	late, merged, now := 0, 0, int64(0)
	for _, e := range es {
		now = max(now, e.at)
		var rest []session
		mine := session{e.key, e.at, e.at, []string{fmt.Sprint(e.offset)}}
		touched := 0
		for _, s := range open {
			switch {
			case s.end+gap+grace < now:
				want = append(want, show(s))
			case s.key == e.key && s.end+gap >= e.at && s.start-gap <= e.at:
				mine.start, mine.end = min(mine.start, s.start), max(mine.end, s.end)
				mine.offsets = append(mine.offsets, s.offsets...)
				touched++
			default:
				rest = append(rest, s)
			}
		}
		if touched > 1 {
			merged++
		}
		if mine.end+gap+grace < now {
			late++
		} else {
			rest = append(rest, mine)
		}
		open = rest
	}

	b := newBench(t, t.TempDir())
	var got []string
	gotLate := 0
	w := &Sessions[*[]byte]{Object: blob, Gap: gap * time.Millisecond, Grace: grace * time.Millisecond,
		Merge: func(into, from *[]byte) error { *into = append(*into, *from...); return nil },
		Closed: func(c *Context, key []byte, w Window, v *[]byte) error {
			got = append(got, show(session{string(key), w.Start.UnixMilli(), w.End.UnixMilli(), strings.Fields(string(*v))}))
			return nil
		},
		Late: func(*Context, *kgo.Record) { gotLate++ },
	}
	b.each(rng, es, func(r *kgo.Record) error {
		return w.Each(b.c, r, r.Key, func(_ Window, v *[]byte) error { *v = fmt.Appendf(*v, "%s ", r.Value); return nil })
	})
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) || gotLate != late {
		t.Fatalf("%d sessions and %d late, want %d and %d", len(got), gotLate, len(want), late)
	}
	t.Logf("%d sessions, %d times two became one, %d late", len(want), merged, late)
	if merged < 50 || late < 10 || len(want) < 300 {
		t.Fatal("not much of a test")
	}
}

// Compares with looking through all records for each window.
func TestSliding(t *testing.T) {
	const size, grace = 100, 100
	rng := rand.New(rand.NewPCG(7, 8))
	es := events(rng, 5000)
	line := func(key string, end int64, offsets []int64) string {
		return fmt.Sprint(key, " ", end, " ", offsets)
	}
	in := func(seen []event, key string, end int64) []int64 {
		var out []event
		for _, e := range seen {
			if e.key == key && e.at <= end && e.at >= end-size {
				out = append(out, e)
			}
		}
		slices.SortFunc(out, func(a, b event) int {
			if a.at != b.at {
				return int(a.at - b.at)
			}
			return int(a.offset - b.offset)
		})
		var os []int64
		for _, e := range out {
			os = append(os, e.offset)
		}
		return os
	}
	var wantNow, wantClosed []string
	late, now := 0, int64(0)
	var seen []event
	ends := map[string]event{}
	for _, e := range es {
		now = max(now, e.at)
		for k, w := range ends { // before the new record can count
			if w.at+grace < now {
				wantClosed = append(wantClosed, line(w.key, w.at, in(seen, w.key, w.at)))
				delete(ends, k)
			}
		}
		if e.at+size+grace < now {
			late++
			continue
		}
		seen = append(seen, e)
		if e.at+grace >= now {
			wantNow = append(wantNow, line(e.key, e.at, in(seen, e.key, e.at)))
			ends[fmt.Sprint(e.key, e.at)] = e
		}
	}

	b := newBench(t, t.TempDir())
	var gotNow, gotClosed []string
	gotLate := 0
	show := func(key []byte, w Window, rs []*kgo.Record) string {
		var os []int64
		for _, r := range rs {
			if string(r.Value) != fmt.Sprint(r.Offset) || w.End.UnixMilli()-w.Start.UnixMilli() != size {
				t.Fatalf("offset %d holds %q", r.Offset, r.Value)
			}
			os = append(os, r.Offset)
		}
		return line(string(key), w.End.UnixMilli(), os)
	}
	w := &Sliding{Store: "s", Size: size * time.Millisecond, Grace: grace * time.Millisecond,
		Closed: func(c *Context, key []byte, w Window, rs []*kgo.Record) error {
			gotClosed = append(gotClosed, show(key, w, rs))
			return nil
		},
		Late: func(*Context, *kgo.Record) { gotLate++ },
	}
	b.each(rng, es, func(r *kgo.Record) error {
		return w.Each(b.c, r, r.Key, func(w Window, rs []*kgo.Record) error { gotNow = append(gotNow, show(r.Key, w, rs)); return nil })
	})
	slices.Sort(gotClosed)
	slices.Sort(wantClosed)
	if !slices.Equal(gotNow, wantNow) || !slices.Equal(gotClosed, wantClosed) || late != gotLate {
		t.Fatalf("now %d of %d, closed %d of %d, late %d of %d", len(gotNow), len(wantNow), len(gotClosed), len(wantClosed), gotLate, late)
	}
	t.Logf("%d closed, %d late", len(gotClosed), late)

	// Nothing may pile up.
	b.check(w.Each(b.c, &kgo.Record{Topic: "in", Key: []byte("x"), Timestamp: ms(now + 1e6)}, []byte("x"), nil))
	n := 0
	b.check(b.c.Range("s", nil, []byte{0xff}, func(k, v []byte) error { n++; return nil }))
	if n != 4 { // the clock, the record, when to close its window, when to forget it
		t.Fatalf("%d entries left", n)
	}
}
