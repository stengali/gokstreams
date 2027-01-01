// Package pattern finds sequences of events: three failed logins and then a
// transfer within five minutes, or an order with no payment within an hour.
//
// Pattern says what to look for. Detector looks for it in the records of a
// gokstreams program, per key, with its state saved as all state is there, so a
// crash neither loses a match nor reports one twice.
//
// The rules for what matches are in the comment on Pattern.
package pattern

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Gap says which events may lie between two events of a match.
type Gap int

const (
	// Skip passes over events that don't fit and takes the first that does.
	Skip Gap = iota
	// Adjacent allows nothing in between: if the very next event of the key
	// doesn't fit, the attempt has failed.
	Adjacent
	// SkipAny takes every event that fits, and also goes on as if it had not, so
	// that later ones are tried as well. This can give very many matches.
	SkipAny
)

// Step is one place in a sequence, taken by one event or several.
type Step[T any] struct {
	// Name finds the step's events in a Match.
	Name string
	// Where says whether an event fits. It gets the events taken so far, too. It
	// must depend on nothing else.
	Where func(e T, sofar *Match[T]) bool

	// Min and Max are how many events the step takes. Left out, it is one. Many
	// as Max means no limit. Each number in between gives a match of its own,
	// unless the step is Greedy.
	Min, Max int
	// Optional steps may also be passed over.
	Optional bool
	// Greedy steps take every event that fits, and only the longest run of them
	// counts. There is no way back: a greedy step that took an event and then
	// misses its Min can't be passed over any more. Not allowed where a match can end, since
	// nobody knows then if the step is over.
	Greedy bool
	// Until ends the step: once it has begun, it takes nothing from the first
	// event on that fits this. It can't begin with such an event either.
	Until func(e T, sofar *Match[T]) bool

	// After is the gap between the step before and this one.
	After Gap
	// Between is the gap between the events of this step.
	Between Gap
	// Without must not fit any event between the step before and this one. If
	// this step is passed over, the same goes for the gap up to the next one.
	Without func(e T, sofar *Match[T]) bool
}

// Many is a Step.Max without limit.
const Many = -1

// Overlap says what happens to other matches once there is one.
type Overlap int

const (
	// All reports every match, also those that share events.
	All Overlap = iota
	// OnePerStart reports only one match for each first event.
	OnePerStart
	// None lets no event be in two matches: after a match, looking starts again
	// behind its last event.
	None
)

// Pattern is a sequence of steps.
//
// Every event that fits the first step begins an attempt. An attempt splits
// wherever there is a choice: take one more event for a step or go on to the next,
// use an optional step or pass it over. Each attempt that gets to the end is a
// match. Of matches that end with the same event the one that began first comes
// first, and if they began together, the one with more events, and then the one
// with the earlier events.
//
// An event that fits the step an attempt waits for is taken, also if it fits
// Without or Absent. An event between two of one step is neither before nor after
// that step, so Without of the next step and Absent do not look at it.
type Pattern[T any] struct {
	Steps []Step[T]
	// Within is the time a match has: its last event comes less than this after
	// its first. It is required, since it decides when state can be forgotten.
	Within time.Duration
	// Absent, if set, makes the match wait until Within is over and then counts it
	// only if no event after the last step fitted this.
	Absent func(e T, sofar *Match[T]) bool
	// Overlap says whether matches may share events.
	Overlap Overlap
	// MaxAttempts is how many attempts one key may have open at a time. More is
	// an error. Default 10,000.
	MaxAttempts int
}

// Event is one event of a match.
type Event[T any] struct {
	Time  time.Time
	Value T

	raw []byte
	seq uint64 // the order of events with the same time
}

// Match is a sequence of events that fits a pattern, or the beginning of one.
type Match[T any] struct {
	p     *Pattern[T]
	taken []taken[T]
}

type taken[T any] struct {
	step int
	*Event[T]
}

// Of returns the values that the step of this name took, in order.
func (m *Match[T]) Of(name string) []T {
	var out []T
	for _, t := range m.taken {
		if m.p.Steps[t.step].Name == name {
			out = append(out, t.Value)
		}
	}
	return out
}

// Each calls fn for all events of the match in order, with the name of their step.
func (m *Match[T]) Each(fn func(step string, e *Event[T])) {
	for _, t := range m.taken {
		fn(m.p.Steps[t.step].Name, t.Event)
	}
}

// Len is the number of events.
func (m *Match[T]) Len() int { return len(m.taken) }

// First and Last are the events at the ends. A Where of the first step gets a
// match without events, for which they are nil.
func (m *Match[T]) First() *Event[T] {
	if len(m.taken) == 0 {
		return nil
	}
	return m.taken[0].Event
}

func (m *Match[T]) Last() *Event[T] {
	if len(m.taken) == 0 {
		return nil
	}
	return m.taken[len(m.taken)-1].Event
}

func (p *Pattern[T]) check() error {
	if len(p.Steps) == 0 || p.Within <= 0 {
		return errors.New("pattern: Steps and Within are required")
	}
	needed := false
	for i, s := range p.Steps {
		lo, hi := s.times()
		switch {
		case s.Where == nil:
			return fmt.Errorf("pattern: step %d (%s) has no Where", i, s.Name)
		case s.Min < 0 || hi < lo:
			return fmt.Errorf("pattern: step %d (%s) wants from %d to %d events", i, s.Name, s.Min, s.Max)
		case s.Greedy && !slices.ContainsFunc(p.Steps[i+1:], func(s Step[T]) bool { return !s.Optional }):
			return fmt.Errorf("pattern: a match could end with step %d (%s), so it can't be Greedy", i, s.Name)
		case i == 0 && s.Without != nil:
			return fmt.Errorf("pattern: the first step (%s) can't have Without", s.Name)
		}
		needed = needed || !s.Optional
	}
	if !needed {
		return errors.New("pattern: every step is Optional")
	}
	return nil
}

func (s *Step[T]) times() (lo, hi int) {
	lo, hi = max(s.Min, 1), s.Max
	switch hi {
	case 0:
		hi = lo
	case Many:
		hi = int(^uint(0) >> 1)
	}
	return
}

// attempt is a match that isn't finished: what it has, and the one step it
// waits for. Where there is a choice there are several attempts.
type attempt[T any] struct {
	taken  []taken[T]
	n      int  // how many events the step of the last one has
	next   int  // the step it waits for, len(Steps) for the time to be over
	passed bool // some event went by since the last one
	over   bool // and one that fitted Until of the last one's step, if Greedy
}

func (a *attempt[T]) at() int {
	if len(a.taken) == 0 {
		return -1
	}
	return a.taken[len(a.taken)-1].step
}

func (a *attempt[T]) end(p *Pattern[T]) time.Time { return a.taken[0].Time.Add(p.Within) }

// fork gives the attempts that go on from a, which has just taken an event or is
// empty, and says whether a is complete as it is.
func (p *Pattern[T]) fork(a attempt[T]) (out []attempt[T], complete bool) {
	i := a.at()
	a.passed, a.over = false, false
	if i >= 0 {
		lo, hi := p.Steps[i].times()
		if a.n < hi {
			a.next = i
			out = append(out, a)
		}
		if a.n < lo {
			return out, false
		}
	}
	for i++; i < len(p.Steps); i++ {
		a.next = i
		out = append(out, a)
		if !p.Steps[i].Optional {
			return out, false
		}
	}
	if p.Absent != nil {
		a.next = i
		return append(out, a), false
	}
	return out, true
}

// feed shows an event to an attempt. It says whether the event was taken, and
// whether the attempt also goes on without it.
func (p *Pattern[T]) feed(a *attempt[T], e *Event[T]) (took, stays bool) {
	m := &Match[T]{p, a.taken}
	if a.next == len(p.Steps) {
		return false, !p.Absent(e.Value, m)
	}
	s, i := &p.Steps[a.next], a.at()
	gap := s.After
	if a.next == i {
		gap = s.Between
	} else {
		// Greedy steps on the way here come first.
		for k := max(i, 0); k < a.next; k++ {
			g := &p.Steps[k]
			if !g.Greedy {
				continue
			}
			if g.Until != nil && g.Until(e.Value, m) {
				a.over = a.over || k == i
				continue
			}
			link := g.After
			if k == i {
				if _, hi := g.times(); a.n >= hi || a.over {
					continue
				}
				link = g.Between
			}
			if !(a.passed && link == Adjacent) && g.Where(e.Value, m) {
				return false, false
			}
		}
	}
	over := s.Until != nil && s.Until(e.Value, m)
	if over && a.next == i {
		return false, false
	}
	fits := s.Where(e.Value, m)
	took = fits && !over
	stays = gap == SkipAny || gap == Skip && !fits
	if stays && i >= 0 && a.next != i {
		// To go on, the event must be one that may lie in between.
		for _, s := range p.Steps[i+1 : a.next+1] {
			if s.Without != nil && s.Without(e.Value, m) {
				return took, false
			}
		}
	}
	return took, stays
}

// step takes one event of a key, later than all before it, and returns the
// attempts that are open now and the matches it completes. Attempts out of time
// must be gone already.
func (p *Pattern[T]) step(open []attempt[T], e *Event[T]) ([]attempt[T], []Match[T], error) {
	var next []attempt[T]
	var found []Match[T]
	show := func(a attempt[T]) {
		took, stays := p.feed(&a, e)
		if took {
			b := attempt[T]{taken: append(slices.Clip(a.taken), taken[T]{a.next, e}), n: 1}
			if a.next == a.at() {
				b.n = a.n + 1
			}
			forks, complete := p.fork(b)
			next = append(next, forks...)
			if complete {
				found = append(found, Match[T]{p, b.taken})
			}
		}
		if stays && len(a.taken) > 0 {
			a.passed = true
			next = append(next, a)
		}
	}
	for _, a := range open {
		show(a)
	}
	first, _ := p.fork(attempt[T]{})
	for _, a := range first {
		show(a)
	}
	limit := cmp.Or(p.MaxAttempts, 10_000)
	if len(next) > limit {
		return nil, nil, fmt.Errorf("pattern: more than %d attempts open for one key", limit)
	}
	found, next = p.choose(found, next)
	return next, found, nil
}

// expire ends the attempts whose time is over at now. Those that only waited for
// that are matches, the others are not.
func (p *Pattern[T]) expire(open []attempt[T], now time.Time) (still []attempt[T], found, failed []Match[T]) {
	for _, a := range open {
		switch {
		case a.end(p).After(now):
			still = append(still, a)
		case a.next == len(p.Steps):
			found = append(found, Match[T]{p, a.taken})
		default:
			m := Match[T]{p, a.taken}
			// The same events may be waiting for several steps.
			if !slices.ContainsFunc(failed, func(o Match[T]) bool { return slices.Equal(o.taken, m.taken) }) {
				failed = append(failed, m)
			}
		}
	}
	found, still = p.choose(found, still)
	return still, found, failed
}

// choose puts matches in order and applies Overlap to them and to what is open.
func (p *Pattern[T]) choose(found []Match[T], open []attempt[T]) ([]Match[T], []attempt[T]) {
	if len(found) == 0 {
		return found, open
	}
	slices.SortStableFunc(found, func(a, b Match[T]) int {
		return cmp.Or(a.First().order(b.First()), cmp.Compare(b.Len(), a.Len()),
			slices.CompareFunc(a.taken, b.taken, func(a, b taken[T]) int { return cmp.Or(a.order(b.Event), cmp.Compare(a.step, b.step)) }))
	})
	if p.Overlap == All {
		return found, open
	}
	var out []Match[T]
	for _, m := range found {
		bars := func(first *Event[T]) bool {
			if p.Overlap == OnePerStart {
				return first.seq == m.First().seq
			}
			return first.order(m.Last()) <= 0
		}
		if slices.ContainsFunc(out, func(o Match[T]) bool {
			if p.Overlap == OnePerStart {
				return o.First().seq == m.First().seq
			}
			return m.First().order(o.Last()) <= 0
		}) {
			continue
		}
		out = append(out, m)
		open = slices.DeleteFunc(open, func(a attempt[T]) bool { return bars(a.taken[0].Event) })
	}
	return out, open
}

func (e *Event[T]) order(o *Event[T]) int {
	return cmp.Or(e.Time.Compare(o.Time), cmp.Compare(e.seq, o.seq))
}
