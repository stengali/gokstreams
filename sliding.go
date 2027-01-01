package gokstreams

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Sliding looks back from every record: the card payments of the last ten
// minutes, at each payment. It keeps the records themselves, and reads all that
// are in the window each time, so it is meant for windows that hold few records
// per key. For many, use Windowed with a small Every.
//
// Time works as in Windowed.
type Sliding struct {
	Store string // used for this only
	// Size is how far back to look. A record exactly that old is included.
	Size time.Duration
	// Grace is how long to wait for records that arrive out of order.
	Grace time.Duration
	// Closed, if set, is called exactly once for each key and time at which
	// there was a record, when no more records can come for that window. The
	// records are in order of time, the last of them at w.End.
	Closed func(c *Context, key []byte, w Window, records []*kgo.Record) error
	// Late, if set, is called for a record that is too old for any window.
	Late func(c *Context, r *kgo.Record)
}

type slidingIndex struct {
	clock clock
	ends  due // windows to close
	old   due // records to forget
}

func (w *Sliding) index(c *Context) *slidingIndex {
	s := c.store(w.Store)
	if x, ok := s.index.(*slidingIndex); ok {
		return x
	}
	x := &slidingIndex{ends: due{letter: 'e'}, old: due{letter: 'o'}}
	x.clock.load(s)
	s.index = x
	return x
}

// Each keeps r and calls fn, which may be nil, with the records of its key that
// are in the window ending at r, as far as they have arrived, r included. Then
// it closes the windows whose time is up. The records carry topic, offset, time,
// key and value.
//
// fn is not called for a record that is older than Grace allows, as part of its
// window may be forgotten. It does still count in the windows after it.
func (w *Sliding) Each(c *Context, r *kgo.Record, key []byte, fn func(w Window, records []*kgo.Record) error) error {
	size, grace := w.Size.Milliseconds(), w.Grace.Milliseconds()
	if size <= 0 || grace < 0 {
		return fmt.Errorf("sliding window of size %v, grace %v is not possible", w.Size, w.Grace)
	}
	at := r.Timestamp.UnixMilli()
	if at < 0 {
		return errors.New("record time is before 1970")
	}
	x := w.index(c)
	x.clock.advance(c, w.Store, at)
	now := x.clock.now - grace
	if err := w.close(c, x, now, size); err != nil {
		return err
	}
	if at+size < now {
		if w.Late != nil {
			w.Late(c, r)
		}
		return nil
	}
	k := binary.BigEndian.AppendUint64(sessionKey('v', key, at), uint64(r.Offset))
	k = append(k, r.Topic...) // several inputs may have the same offset
	c.Put(w.Store, k, append([]byte{}, r.Value...))
	x.old.add(c, w.Store, at+size, k)
	if at >= now && w.Closed != nil {
		x.ends.add(c, w.Store, at, key)
	}
	if fn == nil || at < now {
		return nil
	}
	rs, err := w.records(c, key, at, size)
	if err != nil {
		return err
	}
	return fn(window(at-size, size), rs)
}

func (w *Sliding) records(c *Context, key []byte, end, size int64) ([]*kgo.Record, error) {
	var out []*kgo.Record
	err := c.Range(w.Store, sessionKey('v', key, max(0, end-size)), sessionKey('v', key, end+1), func(k, v []byte) error {
		rest := k[5+len(key):]
		out = append(out, &kgo.Record{Topic: string(rest[16:]), Partition: c.t.partition, Key: key, Value: v,
			Timestamp: time.UnixMilli(int64(binary.BigEndian.Uint64(rest))), Offset: int64(binary.BigEndian.Uint64(rest[8:]))})
		return nil
	})
	return out, err
}

func (w *Sliding) close(c *Context, x *slidingIndex, now, size int64) error {
	err := x.ends.take(c, w.Store, now, func(end int64, key []byte) error {
		if w.Closed == nil {
			return nil
		}
		rs, err := w.records(c, key, end, size)
		if err != nil {
			return err
		}
		return w.Closed(c, key, window(end-size, size), rs)
	})
	if err != nil {
		return err
	}
	return x.old.take(c, w.Store, now, func(_ int64, k []byte) error {
		c.Put(w.Store, k, nil)
		return nil
	})
}
