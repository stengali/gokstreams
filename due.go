package gokstreams

import (
	"encoding/binary"
	"math"
	"time"
)

// due finds what is to be done by a certain time: keys of a plain store that
// begin with one letter and a time. It remembers the earliest one, so that
// asking costs nothing while there is nothing to do.
type due struct {
	letter byte
	first  int64 // nothing is due before this
}

func (d *due) key(at int64, rest []byte) []byte {
	return append(binary.BigEndian.AppendUint64([]byte{d.letter}, uint64(at)), rest...)
}

func (d *due) add(c *Context, store string, at int64, rest []byte) {
	c.Put(store, d.key(at, rest), []byte{})
	d.first = min(d.first, at)
}

func (d *due) remove(c *Context, store string, at int64, rest []byte) {
	c.Put(store, d.key(at, rest), nil)
}

// take removes everything due before end and calls fn for it, earliest first.
func (d *due) take(c *Context, store string, end int64, fn func(at int64, rest []byte) error) error {
	if d.first >= end {
		return nil
	}
	type entry struct {
		at   int64
		rest []byte
	}
	var all []entry
	d.first = math.MaxInt64
	err := c.Range(store, d.key(0, nil), []byte{d.letter + 1}, func(k, _ []byte) error {
		at := int64(binary.BigEndian.Uint64(k[1:]))
		if at >= end {
			d.first = at
			return errFound
		}
		all = append(all, entry{at, k[9:]})
		return nil
	})
	if err != nil && err != errFound {
		return err
	}
	for _, e := range all {
		if c.Get(store, d.key(e.at, e.rest)) == nil {
			continue // removed by fn a moment ago
		}
		d.remove(c, store, e.at, e.rest)
		if err := fn(e.at, e.rest); err != nil {
			return err
		}
	}
	return nil
}

// clock is the newest record time a store has seen in its partition.
type clock struct{ now int64 }

func (x *clock) load(s *store) {
	if b := s.get([]byte(clockKey)); len(b) == 8 {
		x.now = int64(binary.BigEndian.Uint64(b))
	}
}

func (x *clock) advance(c *Context, store string, at int64) {
	if at > x.now {
		x.now = at
		c.Put(store, []byte(clockKey), binary.BigEndian.AppendUint64(nil, uint64(at)))
	}
}

// withLength keeps keys apart when something follows them.
func withLength(letter byte, key []byte) []byte {
	return append(binary.BigEndian.AppendUint32([]byte{letter}, uint32(len(key))), key...)
}

// Timers call you back at a set time. Each key has at most one timer; put a name
// in the key to have more. They are part of the saved state, and go off exactly
// once.
//
// Nothing goes off by itself: call Advance with the time it is. In Process, with
// the time of the record, that makes them follow the time in the data. In
// Config.Tick, with the time it gets, they follow the clock on the wall. Use
// one store for each of the two.
type Timers struct {
	Store string // used for this only
	// Fire is called with the key and the time that was set. It may set the
	// timer again.
	Fire func(c *Context, key []byte, at time.Time) error
}

func (t *Timers) index(c *Context) *due {
	s := c.store(t.Store)
	if d, ok := s.index.(*due); ok {
		return d
	}
	d := &due{letter: 'd'} // first is 0: it has to look
	s.index = d
	return d
}

func timerKey(key []byte) []byte { return append([]byte{'k'}, key...) }

// Set makes the timer of key go off at a time, instead of when it would have. If
// that time has passed, it goes off at the next Advance.
func (t *Timers) Set(c *Context, key []byte, at time.Time) {
	t.Cancel(c, key)
	ms := max(0, at.UnixMilli())
	t.index(c).add(c, t.Store, ms, key)
	c.Put(t.Store, timerKey(key), binary.BigEndian.AppendUint64(nil, uint64(ms)))
}

// Cancel removes the timer of key, if there is one.
func (t *Timers) Cancel(c *Context, key []byte) {
	if b := c.Get(t.Store, timerKey(key)); len(b) == 8 {
		t.index(c).remove(c, t.Store, int64(binary.BigEndian.Uint64(b)), key)
		c.Put(t.Store, timerKey(key), nil)
	}
}

// Advance sets off all timers up to and including now, earliest first. Timers
// that Fire sets for a time that has passed wait for the next call.
func (t *Timers) Advance(c *Context, now time.Time) error {
	return t.index(c).take(c, t.Store, now.UnixMilli()+1, func(at int64, key []byte) error {
		c.Put(t.Store, timerKey(key), nil)
		return t.Fire(c, key, time.UnixMilli(at).UTC())
	})
}
