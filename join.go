package gokstreams

import (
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
// close together: clicks with purchases, say. Each pair is reported once. Records
// without a partner are not reported.
type JoinStreams struct {
	Left, Right string // topics; the same key must be in the same partition number
	Store       string // used for this only
	Within      time.Duration
	// Grace is how long to wait for records that arrive out of order.
	Grace time.Duration
	// Join receives every pair. Left and right carry the topic, offset, time,
	// key and value of the original records, but not their headers.
	Join func(c *Context, left, right *kgo.Record) error
}

// joinIndex lists the records that are waiting for partners.
type joinIndex struct {
	clock int64
	byKey map[string][]*kgo.Record
	// expire groups store keys by the second in which they can be dropped.
	expire map[int64][]waiting
}

type waiting struct {
	key string
	r   *kgo.Record
}

// joinKey is unique per record: side, offset, time, and then the record's key.
func joinKey(side byte, r *kgo.Record) []byte {
	b := append(make([]byte, 0, 17+len(r.Key)), side)
	b = binary.BigEndian.AppendUint64(b, uint64(r.Offset))
	b = binary.BigEndian.AppendUint64(b, uint64(r.Timestamp.UnixMilli()))
	return append(b, r.Key...)
}

func (j *JoinStreams) side(topic string) byte {
	if topic == j.Left {
		return 'L'
	}
	return 'R'
}

// patience is how old a record may be, by the partition's clock, and still join.
func (j *JoinStreams) patience() int64 { return (j.Within + j.Grace).Milliseconds() }

// keep is how long a record waits: a partner that is only just accepted may be
// younger than it by all of Within.
func (j *JoinStreams) keep() int64 { return (2*j.Within + j.Grace).Milliseconds() }

func (j *JoinStreams) index(c *Context) *joinIndex {
	s := c.store(j.Store)
	if x, ok := s.index.(*joinIndex); ok {
		return x
	}
	x := &joinIndex{byKey: map[string][]*kgo.Record{}, expire: map[int64][]waiting{}}
	for k, v := range s.kv {
		if k == clockKey {
			x.clock = int64(binary.BigEndian.Uint64(v))
			continue
		}
		b := []byte(k)
		r := &kgo.Record{Topic: j.Left, Partition: c.t.partition, Value: v, Key: b[17:],
			Offset:    int64(binary.BigEndian.Uint64(b[1:])),
			Timestamp: time.UnixMilli(int64(binary.BigEndian.Uint64(b[9:])))}
		if b[0] == 'R' {
			r.Topic = j.Right
		}
		x.add(k, r, j.keep())
	}
	s.index = x
	return x
}

func (x *joinIndex) add(storeKey string, r *kgo.Record, keep int64) {
	x.byKey[string(r.Key)] = append(x.byKey[string(r.Key)], r)
	sec := (r.Timestamp.UnixMilli()+keep)/1000 + 1
	x.expire[sec] = append(x.expire[sec], waiting{storeKey, r})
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
		j.drop(c, x)
	}
	if at+j.patience() < x.clock {
		return nil // too late: its partners may be gone already
	}
	// Partners first, so that a record never waits for itself. The ones kept
	// longer than promised, for up to a second, are still valid partners.
	for _, o := range x.byKey[string(r.Key)] {
		if d := o.Timestamp.UnixMilli() - at; o.Topic == r.Topic || d > j.Within.Milliseconds() || -d > j.Within.Milliseconds() {
			continue
		}
		left, right := r, o
		if r.Topic == j.Right {
			left, right = o, r
		}
		if err := j.Join(c, left, right); err != nil {
			return err
		}
	}
	k := joinKey(j.side(r.Topic), r)
	if r.Value == nil {
		r.Value = []byte{}
	}
	c.Put(j.Store, k, r.Value)
	x.add(string(k), &kgo.Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Timestamp: r.Timestamp, Key: r.Key, Value: r.Value}, j.keep())
	return nil
}

func (j *JoinStreams) drop(c *Context, x *joinIndex) {
	now := x.clock / 1000
	for sec, ws := range x.expire {
		if sec > now {
			continue
		}
		for _, w := range ws {
			c.Put(j.Store, []byte(w.key), nil)
			key := string(w.r.Key)
			rest := x.byKey[key][:0]
			for _, r := range x.byKey[key] {
				if r != w.r {
					rest = append(rest, r)
				}
			}
			if len(rest) == 0 {
				delete(x.byKey, key)
			} else {
				x.byKey[key] = rest
			}
		}
		delete(x.expire, sec)
	}
}
