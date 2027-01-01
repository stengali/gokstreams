package pattern

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Detector looks for a pattern among the records of each key.
//
// Time is the time of the records, and it goes forward with the newest record of
// the partition. Records may arrive out of order by up to Grace: each waits that
// long, and is then looked at in its place. So matches come that much later too.
// Nothing happens while a partition is silent.
type Detector[T any] struct {
	Store   string // used for this only
	Pattern Pattern[T]
	// Decode reads an event from the value of a record, such as
	// gokstreams.JSON[Login]().Decode. Events are saved as they came.
	Decode func([]byte) (T, error)
	// Grace is how long to wait for records that arrive out of order.
	Grace time.Duration

	// Found is called once for each match.
	Found func(c *gokstreams.Context, key []byte, m *Match[T]) error
	// TimedOut, if set, is called for the beginning of a match that did not get
	// to its end Within the time.
	TimedOut func(c *gokstreams.Context, key []byte, m *Match[T]) error
	// Late, if set, is called for a record that came later than Grace allows.
	// It is not looked at.
	Late func(c *gokstreams.Context, r *kgo.Record)

	once sync.Once
	bad  error // what is wrong with the settings
}

// The store holds: the head, under "h"; records that wait for their turn, under
// 'q', time, number and key; open attempts, under 'a' and key; and when the first
// of those runs out, under 'd', time and key.
type head struct {
	now          int64 // newest record time
	queue, until int64 // nothing waits, or runs out, before these
	seq          int64
}

func (d *Detector[T]) head(c *gokstreams.Context) head {
	b := c.Get(d.Store, []byte("h"))
	if len(b) != 32 {
		return head{queue: math.MaxInt64, until: math.MaxInt64}
	}
	n := func(i int) int64 { return int64(binary.BigEndian.Uint64(b[8*i:])) }
	return head{n(0), n(1), n(2), n(3)}
}

func (d *Detector[T]) save(c *gokstreams.Context, h *head) {
	b := make([]byte, 0, 32)
	for _, v := range []int64{h.now, h.queue, h.until, h.seq} {
		b = binary.BigEndian.AppendUint64(b, uint64(v))
	}
	c.Put(d.Store, []byte("h"), b)
}

func timeKey(letter byte, at int64, rest ...byte) []byte {
	return append(binary.BigEndian.AppendUint64([]byte{letter}, uint64(at)), rest...)
}

// Add shows a record to the detector, as an event of key.
func (d *Detector[T]) Add(c *gokstreams.Context, r *kgo.Record, key []byte) error {
	d.once.Do(func() {
		d.bad = d.Pattern.check()
		if d.bad == nil && (d.Decode == nil || d.Found == nil || d.Grace < 0 || d.Pattern.Within < time.Millisecond) {
			d.bad = errors.New("pattern: Detector needs Decode, Found, a Grace of 0 or more, and Within of a millisecond or more")
		}
	})
	if d.bad != nil {
		return d.bad
	}
	at := r.Timestamp.UnixMilli()
	if at < 0 {
		return errors.New("pattern: record time is before 1970")
	}
	v, err := d.Decode(r.Value)
	if err != nil {
		return fmt.Errorf("pattern: decode: %w", err)
	}
	h := d.head(c)
	defer func() { d.save(c, &h) }()
	h.now = max(h.now, at)
	ready := h.now - d.Grace.Milliseconds() // everything up to this can be looked at
	if at < ready {
		if d.Late != nil {
			d.Late(c, r)
		}
		return d.advance(c, &h, ready)
	}
	h.seq++
	if at == ready && h.queue > at {
		// Nothing can come before it.
		e := &Event[T]{Time: time.UnixMilli(at).UTC(), Value: v, raw: slices.Clone(r.Value), seq: uint64(h.seq)}
		if err := d.look(c, &h, key, e, at); err != nil {
			return err
		}
	} else {
		c.Put(d.Store, append(timeKey('q', at, binary.BigEndian.AppendUint64(nil, uint64(h.seq))...), key...), notNil(slices.Clone(r.Value)))
		h.queue = min(h.queue, at)
	}
	return d.advance(c, &h, ready)
}

func notNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

var errStop = errors.New("stop")

// due takes the entries of a letter up to and including a time out of the store
// and returns them, and the time of the next one.
func (d *Detector[T]) due(c *gokstreams.Context, letter byte, upto int64) (keys, values [][]byte, next int64, err error) {
	next = math.MaxInt64
	err = c.Range(d.Store, []byte{letter}, []byte{letter + 1}, func(k, v []byte) error {
		if at := int64(binary.BigEndian.Uint64(k[1:])); at > upto {
			next = at
			return errStop
		}
		keys, values = append(keys, slices.Clone(k)), append(values, slices.Clone(v))
		return nil
	})
	if err == errStop {
		err = nil
	}
	for _, k := range keys {
		c.Put(d.Store, k, nil)
	}
	return
}

func (d *Detector[T]) advance(c *gokstreams.Context, h *head, ready int64) error {
	if h.queue <= ready {
		keys, values, next, err := d.due(c, 'q', ready)
		if err != nil {
			return err
		}
		h.queue = next
		for i, k := range keys {
			v, err := d.Decode(values[i])
			if err != nil {
				return fmt.Errorf("pattern: decode: %w", err)
			}
			at := int64(binary.BigEndian.Uint64(k[1:]))
			e := &Event[T]{Time: time.UnixMilli(at).UTC(), Value: v, raw: values[i], seq: binary.BigEndian.Uint64(k[9:])}
			if err := d.look(c, h, k[17:], e, at); err != nil {
				return err
			}
		}
	}
	if h.until <= ready {
		keys, _, next, err := d.due(c, 'd', ready)
		if err != nil {
			return err
		}
		h.until = next
		for _, k := range keys {
			if err := d.look(c, h, k[9:], nil, ready); err != nil {
				return err
			}
		}
	}
	return nil
}

// look ends what is out of time for a key and then shows it an event, if any.
func (d *Detector[T]) look(c *gokstreams.Context, h *head, key []byte, e *Event[T], now int64) error {
	p, place := &d.Pattern, append([]byte{'a'}, key...)
	open, err := d.load(c.Get(d.Store, place))
	if err != nil {
		return fmt.Errorf("pattern: store %s, key %q: %w", d.Store, key, err)
	}
	had, was := len(open) > 0, first(p, open)

	open, found, failed := p.expire(open, time.UnixMilli(now))
	if e != nil {
		var more []Match[T]
		if open, more, err = p.step(open, e); err != nil {
			return fmt.Errorf("%w (%q)", err, key)
		}
		found = append(found, more...)
	}

	is := first(p, open)
	if was != is {
		if was != math.MaxInt64 {
			c.Put(d.Store, timeKey('d', was, key...), nil)
		}
		if is != math.MaxInt64 {
			c.Put(d.Store, timeKey('d', is, key...), []byte{})
			h.until = min(h.until, is)
		}
	}
	if len(open) > 0 {
		c.Put(d.Store, place, dump(open))
	} else if had {
		c.Put(d.Store, place, nil)
	}
	if d.TimedOut != nil {
		for i := range failed {
			if err := d.TimedOut(c, key, &failed[i]); err != nil {
				return err
			}
		}
	}
	for i := range found {
		if err := d.Found(c, key, &found[i]); err != nil {
			return err
		}
	}
	return nil
}

// first is the time at which the first of the attempts runs out.
func first[T any](p *Pattern[T], open []attempt[T]) int64 {
	at := int64(math.MaxInt64)
	for _, a := range open {
		at = min(at, a.end(p).UnixMilli())
	}
	return at
}

// dump writes attempts down: first the events, each once, and then the attempts
// with the numbers of theirs.
func dump[T any](open []attempt[T]) []byte {
	var events []*Event[T]
	number := map[*Event[T]]uint64{}
	for _, a := range open {
		for _, t := range a.taken {
			if _, ok := number[t.Event]; !ok {
				number[t.Event] = uint64(len(events))
				events = append(events, t.Event)
			}
		}
	}
	n := binary.AppendUvarint
	b := n([]byte{1}, uint64(len(events))) // 1 is the version of this format
	for _, e := range events {
		b = n(n(n(b, uint64(e.Time.UnixMilli())), e.seq), uint64(len(e.raw)))
		b = append(b, e.raw...)
	}
	b = n(b, uint64(len(open)))
	for _, a := range open {
		passed := uint64(0)
		if a.passed {
			passed = 1
		}
		if a.over {
			passed = 3
		}
		b = n(n(n(n(b, uint64(a.n)), uint64(a.next)), passed), uint64(len(a.taken)))
		for _, t := range a.taken {
			b = n(n(b, uint64(t.step)), number[t.Event])
		}
	}
	return b
}

func (d *Detector[T]) load(b []byte) ([]attempt[T], error) {
	if b == nil {
		return nil, nil
	}
	bad := b[0] != 1
	b = b[1:]
	n := func() int {
		v, size := binary.Uvarint(b)
		if size <= 0 || v > math.MaxInt64 {
			bad, b = true, nil
			return 0
		}
		b = b[size:]
		return int(v)
	}
	var events []*Event[T]
	for i := n(); i > 0 && !bad; i-- {
		e := &Event[T]{Time: time.UnixMilli(int64(n())).UTC(), seq: uint64(n())}
		size := n()
		if bad || size > len(b) {
			bad = true
			break
		}
		e.raw, b = slices.Clone(b[:size]), b[size:]
		var err error
		if e.Value, err = d.Decode(e.raw); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	var open []attempt[T]
	for i := n(); i > 0 && !bad; i-- {
		a := attempt[T]{n: n(), next: n()}
		flags := n()
		a.passed, a.over = flags&1 != 0, flags&2 != 0
		for j := n(); j > 0 && !bad; j-- {
			step, e := n(), n()
			if step >= len(d.Pattern.Steps) || e >= len(events) {
				bad = true
				break
			}
			a.taken = append(a.taken, taken[T]{step, events[e]})
		}
		bad = bad || len(a.taken) == 0 || a.next > len(d.Pattern.Steps)
		open = append(open, a)
	}
	if bad {
		return nil, errors.New("the saved state doesn't fit the pattern; a changed pattern needs a new store name")
	}
	return open, nil
}
