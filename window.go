package gokstreams

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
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

// clockKey is where a store keeps its clock. Window keys are longer.
const clockKey = "t"

// windowIndex lists the open windows of one store by start time.
type windowIndex struct {
	clock int64
	open  map[int64]map[string]struct{}
}

func windowKey(key string, start int64) []byte {
	return binary.BigEndian.AppendUint64([]byte(key), uint64(start))
}

func (w *Windowed[T]) index(c *Context) *windowIndex {
	s := c.store(w.Object.Store)
	if x, ok := s.index.(*windowIndex); ok {
		return x
	}
	x := &windowIndex{open: map[int64]map[string]struct{}{}}
	if b := s.kv[clockKey]; len(b) == 8 {
		x.clock = int64(binary.BigEndian.Uint64(b))
	}
	for k := range s.objects {
		x.add(k[:len(k)-8], int64(binary.BigEndian.Uint64([]byte(k[len(k)-8:]))))
	}
	s.index = x
	return x
}

func (x *windowIndex) add(key string, start int64) {
	if x.open[start] == nil {
		x.open[start] = map[string]struct{}{}
	}
	x.open[start][key] = struct{}{}
}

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
	x := w.index(c)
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
		v, err := w.Object.Get(c, windowKey(string(key), start))
		if err != nil {
			return err
		}
		x.add(string(key), start)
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
		keys := make([]string, 0, len(x.open[start]))
		for k := range x.open[start] {
			keys = append(keys, k)
		}
		slices.SortFunc(keys, strings.Compare)
		for _, k := range keys {
			wk := windowKey(k, start)
			if w.Closed != nil {
				v, err := w.Object.Get(c, wk)
				if err != nil {
					return err
				}
				if err := w.Closed(c, []byte(k), window(start, size), v); err != nil {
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
