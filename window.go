package gokstreams

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Window is the time span [Start, End) that a result belongs to.
type Window struct{ Start, End time.Time }

// Windowed keeps one object per key and time window: orders per customer per
// five minutes, say. Time is the time in the records, not the clock on the wall,
// so a replay gives the same answer.
//
// Each partition has its own clock: the newest record time it has seen. A
// window closes once that clock passes its end by Grace. So windows stay open
// while no records arrive, and a record with a wrong, far-off future time
// closes windows early.
type Windowed[T any] struct {
	// Object says what is kept per key and window. Its store must be used for
	// this only.
	Object *Object[T]
	Size   time.Duration
	// Every is the distance between window starts. Zero means Size, so that
	// each record falls in one window. Smaller makes windows overlap.
	Every time.Duration
	// Grace is how long to wait for records that arrive out of order.
	Grace time.Duration
	// Closed, if set, is called exactly once per window, with its final value.
	Closed func(c *Context, key []byte, w Window, v T) error
	// Late, if set, is called for a record that came after a window had closed.
	// Such a record is not counted in that window.
	Late func(c *Context, r *kgo.Record, w Window)
}

// clockKey is where a store keeps its clock.
const clockKey = "t"

// windowIndex is the clock of a store and the start times of its open windows.
type windowIndex struct {
	clock int64
	open  map[int64]struct{}
}

// windowKey sorts by start time, so that what is due is found together.
func windowKey(start int64, key []byte) []byte {
	return append(binary.BigEndian.AppendUint64(nil, uint64(start)), key...)
}

func (w *Windowed[T]) index(c *Context) (*windowIndex, error) {
	s := c.store(w.Object.Store)
	if x, ok := s.index.(*windowIndex); ok {
		return x, nil
	}
	x := &windowIndex{open: map[int64]struct{}{}}
	if b := s.get([]byte(clockKey)); len(b) == 8 {
		x.clock = int64(binary.BigEndian.Uint64(b))
	}
	starts, err := s.windowStarts()
	if err != nil {
		return nil, err
	}
	for _, start := range starts {
		x.open[start] = struct{}{}
	}
	s.index = x
	return x, nil
}

// windowStarts jumps from one start time on disk to the next.
func (s *store) windowStarts() ([]int64, error) {
	var out []int64
	p := s.prefix + string(pageKey)
	for from := int64(0); ; from = out[len(out)-1] + 1 {
		found := int64(-1)
		err := s.d.scan(p+string(windowKey(from, nil)), p+"\xff", func(k, _ []byte) error {
			found = bigEndian(k[len(p):])
			return errFound
		})
		if err != nil && err != errFound {
			return nil, err
		}
		if found < 0 {
			return out, nil
		}
		out = append(out, found)
	}
}

func bigEndian(b []byte) int64 { return int64(binary.BigEndian.Uint64(b)) }

var errFound = errors.New("found")

// Each calls fn with the object of every open window that r falls in, to be
// changed in place, and then closes the windows whose time is up.
func (w *Windowed[T]) Each(c *Context, r *kgo.Record, key []byte, fn func(Window, T) error) error {
	size, every, grace := w.Size.Milliseconds(), w.Every.Milliseconds(), w.Grace.Milliseconds()
	if every == 0 {
		every = size
	}
	if size <= 0 || every <= 0 || every > size || grace < 0 {
		return fmt.Errorf("window of size %v, every %v, grace %v is not possible", w.Size, w.Every, w.Grace)
	}
	at := r.Timestamp.UnixMilli()
	if at < 0 {
		return errors.New("record time is before 1970")
	}
	x, err := w.index(c)
	if err != nil {
		return err
	}
	if at > x.clock {
		x.clock = at
		c.Put(w.Object.Store, []byte(clockKey), binary.BigEndian.AppendUint64(nil, uint64(at)))
	}
	for start := max(0, at-size+every) / every * every; start <= at; start += every {
		win := window(start, size)
		if start+size <= x.clock-grace {
			if w.Late != nil {
				w.Late(c, r, win)
			}
			continue
		}
		v, err := w.Object.Get(c, windowKey(start, key))
		if err != nil {
			return err
		}
		x.open[start] = struct{}{}
		if err := fn(win, v); err != nil {
			return err
		}
	}
	return w.close(c, x, size, grace)
}

func (w *Windowed[T]) close(c *Context, x *windowIndex, size, grace int64) error {
	var due []int64
	for start := range x.open {
		if start+size <= x.clock-grace {
			due = append(due, start)
		}
	}
	slices.Sort(due)
	for _, start := range due {
		keys, err := c.store(w.Object.Store).objectKeys(string(windowKey(start, nil)), string(windowKey(start+1, nil)))
		if err != nil {
			return err
		}
		for _, k := range keys {
			wk := []byte(k)
			if w.Closed != nil {
				v, err := w.Object.Get(c, wk)
				if err != nil {
					return err
				}
				if err := w.Closed(c, wk[8:], window(start, size), v); err != nil {
					return err
				}
			}
			w.Object.Delete(c, wk)
		}
		delete(x.open, start)
	}
	return nil
}

func window(start, size int64) Window {
	return Window{time.UnixMilli(start).UTC(), time.UnixMilli(start + size).UTC()}
}
