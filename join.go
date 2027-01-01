package gokstreams

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// JoinTable looks up each record of one topic in a table that another topic
// keeps up to date: orders with the customer's current address, say. Records
// with the same key must be in the same partition number of both topics.
//
// The library reads the two topics in order of record time as far as it can, so
// an order normally meets the table as it was when the order was made.
func JoinTable(stream, table, store string, join func(c *Context, r *kgo.Record, row []byte) error) Processor {
	return func(c *Context, r *kgo.Record) error {
		switch r.Topic {
		case table:
			c.Put(store, r.Key, r.Value)
			return nil
		case stream:
			return join(c, r, c.Get(store, r.Key)) // row is nil if there is none
		}
		return fmt.Errorf("topic %s is not part of this join", r.Topic)
	}
}

// JoinStreams pairs records of two topics that have the same key and happened
// close together: clicks with purchases, say. Each pair is reported once. So
// are, if asked for, records that found no partner.
type JoinStreams struct {
	Left, Right string // topics; the same key must be in the same partition number
	Store       string // used for this only
	Within      time.Duration
	// Grace is how long to wait for records that arrive out of order.
	Grace time.Duration
	// Join receives every pair. Left and right carry the topic, offset, time,
	// key and value of the original records, but not their headers.
	Join func(c *Context, left, right *kgo.Record) error
	// Unmatched, if set, receives every record that found no partner, once no
	// partner can come any more. What SQL calls a left join handles those of
	// the Left topic here and ignores the others; a full outer join handles
	// both. Time is the time in the records: while none arrive, none are given
	// up on. Setting this for a join that already has state affects new records
	// only.
	Unmatched func(c *Context, r *kgo.Record) error
	// Late, if set, receives records that came too late to be joined. They are
	// not reported as Unmatched.
	Late func(c *Context, r *kgo.Record) error
}

// The entry that tells when a record expires also says how the record is doing.
const (
	notTracked = iota // there was no Unmatched
	alone
	matched
)

// patience is how old a record may be, by the partition's clock, and still join.
func (j *JoinStreams) patience() int64 { return (j.Within + j.Grace).Milliseconds() }

// keep is how long a record waits: a partner that is only just accepted may be
// younger than it by all of Within.
func (j *JoinStreams) keep() int64 { return (2*j.Within + j.Grace).Milliseconds() }

// Every waiting record has two entries: one to find it by key, side and time,
// and one to find it when its time is up.
//
//	w, length of key, key, side, time, offset -> value
//	e, second in which it expires, the whole other key -> how it is doing
func waitKey(key []byte, side byte, at, offset int64) []byte {
	b := append(make([]byte, 0, 22+len(key)), 'w')
	b = binary.BigEndian.AppendUint32(b, uint32(len(key)))
	b = append(append(b, key...), side)
	b = binary.BigEndian.AppendUint64(b, uint64(at))
	return binary.BigEndian.AppendUint64(b, uint64(offset))
}

func expireKey(second int64, key []byte) []byte {
	return append(binary.BigEndian.AppendUint64([]byte{'e'}, uint64(second)), key...)
}

// expiry is the second entry of a record that waits under k.
func (j *JoinStreams) expiry(at int64, k []byte) []byte {
	return expireKey((at+j.keep())/1000+1, k)
}

func (j *JoinStreams) side(topic string) byte {
	if topic == j.Left {
		return 'L'
	}
	return 'R'
}

// joinIndex is the partition's clock, and up to where expired records are gone.
type joinIndex struct{ clock, dropped int64 }

func (j *JoinStreams) index(c *Context) *joinIndex {
	s := c.store(j.Store)
	if x, ok := s.index.(*joinIndex); ok {
		return x
	}
	x := &joinIndex{}
	if b := s.get([]byte(clockKey)); len(b) == 8 {
		x.clock = int64(binary.BigEndian.Uint64(b))
	}
	s.index = x
	return x
}

// Process is the Processor of the join.
func (j *JoinStreams) Process(c *Context, r *kgo.Record) error {
	if j.Left == j.Right || (r.Topic != j.Left && r.Topic != j.Right) {
		return fmt.Errorf("join of %q and %q cannot take a record of %q", j.Left, j.Right, r.Topic)
	}
	at := r.Timestamp.UnixMilli()
	if at < 0 {
		return errors.New("record time is before 1970")
	}
	x := j.index(c)
	if at > x.clock {
		x.clock = at
		c.Put(j.Store, []byte(clockKey), binary.BigEndian.AppendUint64(nil, uint64(at)))
		if err := j.drop(c, x, r.Partition); err != nil {
			return err
		}
	}
	if at+j.patience() < x.clock {
		if j.Late != nil { // its partners may be gone already
			return j.Late(c, r)
		}
		return nil
	}
	state := byte(notTracked)
	if j.Unmatched != nil {
		state = alone
	}
	mine := j.side(r.Topic)
	other := byte('L')
	if mine == 'L' {
		other = 'R'
	}
	within := j.Within.Milliseconds()
	err := c.Range(j.Store, waitKey(r.Key, other, max(0, at-within), 0), waitKey(r.Key, other, at+within+1, 0), func(k, v []byte) error {
		o := j.waiting(r.Partition, k, v)
		if j.Unmatched != nil {
			state = matched
			e := j.expiry(o.Timestamp.UnixMilli(), k)
			if s := c.Get(j.Store, e); len(s) == 1 && s[0] == alone {
				c.Put(j.Store, e, []byte{matched})
			}
		}
		if mine == 'L' {
			return j.Join(c, r, o)
		}
		return j.Join(c, o, r)
	})
	if err != nil {
		return err
	}
	value := r.Value
	if value == nil {
		value = []byte{}
	}
	k := waitKey(r.Key, mine, at, r.Offset)
	c.Put(j.Store, k, value)
	c.Put(j.Store, j.expiry(at, k), []byte{state})
	return nil
}

// waiting turns a stored entry back into the record it was made from.
func (j *JoinStreams) waiting(partition int32, k, v []byte) *kgo.Record {
	n := len(k)
	topic := j.Right
	if k[n-17] == 'L' {
		topic = j.Left
	}
	return &kgo.Record{Topic: topic, Partition: partition, Key: bytes.Clone(k[5 : n-17]), Value: v,
		Offset:    int64(binary.BigEndian.Uint64(k[n-8:])),
		Timestamp: time.UnixMilli(int64(binary.BigEndian.Uint64(k[n-16:])))}
}

func (j *JoinStreams) drop(c *Context, x *joinIndex, partition int32) error {
	now := x.clock / 1000
	if now <= x.dropped {
		return nil
	}
	err := c.Range(j.Store, expireKey(x.dropped, nil), expireKey(now+1, nil), func(k, state []byte) error {
		if j.Unmatched != nil && len(state) == 1 && state[0] == alone {
			if err := j.Unmatched(c, j.waiting(partition, k[9:], c.Get(j.Store, k[9:]))); err != nil {
				return err
			}
		}
		c.Put(j.Store, k, nil)
		c.Put(j.Store, k[9:], nil)
		return nil
	})
	x.dropped = now
	return err
}
