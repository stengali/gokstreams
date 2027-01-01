package gokstreams

import (
	"encoding/binary"
	"fmt"
	"time"
)

// Expiring is a store whose values go away by themselves when they have not been
// written for a while.
//
// As with Timers, time is what you tell Advance: in Process the time of the
// record, or in Config.Tick the clock on the wall, but not both for one store.
// An earlier time than before is ignored. It counts from the last Advance when a
// value was written.
type Expiring struct {
	Store string // used for this only
	// After is how long a value lives.
	After time.Duration
	// Expired, if set, is called once for each value that goes away by itself.
	Expired func(c *Context, key, value []byte) error
}

// The store holds the values under 'v' and key, each behind the time it expires
// at, and under 'd', time and key when to look at a key. Writing a value again
// leaves the latter alone: when that time comes, it is set anew.
type expiringIndex struct {
	clock clock
	looks due
}

func (e *Expiring) index(c *Context) *expiringIndex {
	s := c.store(e.Store)
	if x, ok := s.index.(*expiringIndex); ok {
		return x
	}
	x := &expiringIndex{looks: due{letter: 'd'}}
	x.clock.load(s)
	s.index = x
	return x
}

func expiringKey(key []byte) []byte { return append([]byte{'v'}, key...) }

// Get returns the value of key, or nil.
func (e *Expiring) Get(c *Context, key []byte) []byte {
	if b := c.Get(e.Store, expiringKey(key)); len(b) >= 8 {
		return b[8:]
	}
	return nil
}

// Put sets a value, and its time begins again. A nil value deletes it at once.
func (e *Expiring) Put(c *Context, key, value []byte) {
	k := expiringKey(key)
	old := c.Get(e.Store, k)
	if value == nil {
		if old != nil {
			// The entry for when to look stays, and is found to be of no use then.
			c.Put(e.Store, k, nil)
		}
		return
	}
	x := e.index(c)
	at := x.clock.now + max(1, e.After.Milliseconds())
	c.Put(e.Store, k, append(binary.BigEndian.AppendUint64(nil, uint64(at)), value...))
	if old == nil {
		x.looks.add(c, e.Store, at, key)
	}
}

// Range calls fn for the keys from <= key < to, in order, and for all from from
// on if to is nil.
func (e *Expiring) Range(c *Context, from, to []byte, fn func(key, value []byte) error) error {
	end := []byte{'v' + 1}
	if to != nil {
		end = expiringKey(to)
	}
	return c.Range(e.Store, expiringKey(from), end, func(k, v []byte) error { return fn(k[1:], v[8:]) })
}

// Advance says what time it is, and removes the values whose time is up.
func (e *Expiring) Advance(c *Context, now time.Time) error {
	if e.After <= 0 {
		return fmt.Errorf("store %s: Expiring needs After", e.Store)
	}
	x := e.index(c)
	x.clock.advance(c, e.Store, now.UnixMilli())
	return x.looks.take(c, e.Store, x.clock.now+1, func(_ int64, key []byte) error {
		k := expiringKey(key)
		b := c.Get(e.Store, k)
		if len(b) < 8 {
			return nil // deleted by hand
		}
		if at := int64(binary.BigEndian.Uint64(b)); at > x.clock.now {
			x.looks.add(c, e.Store, at, key)
			return nil
		}
		c.Put(e.Store, k, nil)
		if e.Expired != nil {
			return e.Expired(c, key, b[8:])
		}
		return nil
	})
}
