package gokstreams

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Sessions keeps one object per key and burst of activity: a visit to a web
// site, say, that ends when nothing was heard from the visitor for half an
// hour. A late record can join two sessions into one.
//
// Time works as in Windowed. A session closes once its partition's clock is
// past its last record by more than Gap plus Grace. Then it is final, and a
// record that would still have belonged to it begins a new session or is late.
type Sessions[T any] struct {
	// Object says what is kept per session. Its store must be used for this only.
	Object *Object[T]
	// Gap is the longest silence within a session.
	Gap time.Duration
	// Grace is how long to wait for records that arrive out of order.
	Grace time.Duration
	// Merge adds from to into.
	Merge func(into, from T) error
	// Closed, if set, is called exactly once per session, with its final value.
	// The window goes from the first record of the session to its last one,
	// both included.
	Closed func(c *Context, key []byte, w Window, v T) error
	// Late, if set, is called for a record that is too old to count.
	Late func(c *Context, r *kgo.Record)
}

// The store holds, per session: its end, under key and start; the same in the
// order in which sessions will close; and the object.
type sessionIndex struct {
	clock clock
	ends  due
}

func (w *Sessions[T]) index(c *Context) *sessionIndex {
	s := c.store(w.Object.Store)
	if x, ok := s.index.(*sessionIndex); ok {
		return x
	}
	x := &sessionIndex{ends: due{letter: 'e'}}
	x.clock.load(s)
	s.index = x
	return x
}

func sessionKey(letter byte, key []byte, start int64) []byte {
	return binary.BigEndian.AppendUint64(withLength(letter, key), uint64(start))
}

// Each calls fn with the object of the session that r belongs to, to be changed
// in place, and then closes the sessions whose time is up.
func (w *Sessions[T]) Each(c *Context, r *kgo.Record, key []byte, fn func(Window, T) error) error {
	gap, grace, store := w.Gap.Milliseconds(), w.Grace.Milliseconds(), w.Object.Store
	if gap <= 0 || grace < 0 || w.Merge == nil {
		return fmt.Errorf("sessions with gap %v, grace %v need a positive gap, and Merge", w.Gap, w.Grace)
	}
	at := r.Timestamp.UnixMilli()
	if at < 0 {
		return errors.New("record time is before 1970")
	}
	x := w.index(c)
	x.clock.advance(c, store, at)
	closed := x.clock.now - gap - grace // what ended before this
	if err := w.close(c, x, closed); err != nil {
		return err
	}

	// The sessions that this record touches become one.
	type session struct{ start, end int64 }
	var near []session
	err := c.Range(store, sessionKey('s', key, 0), sessionKey('s', key, at+gap+1), func(k, v []byte) error {
		s := session{int64(binary.BigEndian.Uint64(k[len(k)-8:])), int64(binary.BigEndian.Uint64(v))}
		if s.end >= at-gap {
			near = append(near, s)
		}
		return nil
	})
	if err != nil {
		return err
	}
	start, end := at, at
	for _, s := range near {
		start, end = min(start, s.start), max(end, s.end)
	}
	if end < closed {
		if w.Late != nil {
			w.Late(c, r)
		}
		return nil
	}
	v, err := w.Object.Get(c, sessionKey('o', key, start))
	if err != nil {
		return err
	}
	for _, s := range near {
		if s.start != start {
			from, err := w.Object.Get(c, sessionKey('o', key, s.start))
			if err != nil {
				return err
			}
			if err := w.Merge(v, from); err != nil {
				return err
			}
			w.Object.Delete(c, sessionKey('o', key, s.start))
			c.Put(store, sessionKey('s', key, s.start), nil)
		}
		x.ends.remove(c, store, s.end, sessionKey('s', key, s.start))
	}
	c.Put(store, sessionKey('s', key, start), binary.BigEndian.AppendUint64(nil, uint64(end)))
	x.ends.add(c, store, end, sessionKey('s', key, start))
	return fn(window(start, end-start), v)
}

func (w *Sessions[T]) close(c *Context, x *sessionIndex, before int64) error {
	return x.ends.take(c, w.Object.Store, before, func(end int64, k []byte) error {
		key, start := k[5:len(k)-8], int64(binary.BigEndian.Uint64(k[len(k)-8:]))
		if w.Closed != nil {
			v, err := w.Object.Get(c, sessionKey('o', key, start))
			if err != nil {
				return err
			}
			if err := w.Closed(c, key, window(start, end-start), v); err != nil {
				return err
			}
		}
		w.Object.Delete(c, sessionKey('o', key, start))
		c.Put(w.Object.Store, k, nil)
		return nil
	})
}
