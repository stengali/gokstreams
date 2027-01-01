package gokstreams

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// store is the in-memory state of one task under one name. Changes are
// collected and written to the changelog once per commit, so a key that changes
// a thousand times between two commits costs one record, not a thousand.
type store struct {
	kv      map[string][]byte
	changed map[string]struct{}
	objects map[string]*object
	index   any // what windows and joins derive from the state, built on first use
}

// object is a value kept decoded between records, such as a sketch.
type object struct {
	live   any  // nil until used after a restore, or once deleted
	gone   bool // deleted since the last save, so saved no longer counts
	encode func(any) ([]byte, error)
	saved  []byte // what the changelog holds
}

func newStore() *store {
	return &store{kv: map[string][]byte{}, changed: map[string]struct{}{}, objects: map[string]*object{}}
}

// Object describes a kind of state that is a Go value rather than bytes. It is
// decoded once, changed in place by many records, and encoded once per commit.
//
// Large values are saved in pages and only the pages that changed are written.
// A 64 KB Count-Min sketch that saw one new item costs a few small records.
//
// Use a store either for objects or for plain values, not for both.
type Object[T any] struct {
	Store  string
	New    func() (T, error)
	Encode func(T) ([]byte, error) // must not return memory that T goes on using
	Decode func([]byte) (T, error)
}

// Get returns the object for key, new if there is none yet, to be changed in
// place. It is valid only during this call of the Processor.
func (k *Object[T]) Get(c *Context, key []byte) (T, error) {
	var none T
	s := c.store(k.Store)
	o := s.objects[string(key)]
	if o == nil {
		o = &object{}
		s.objects[string(key)] = o
	}
	if o.live == nil {
		var v T
		var err error
		if o.saved != nil && !o.gone {
			v, err = k.Decode(o.saved)
		} else {
			v, err = k.New()
		}
		if err != nil {
			return none, fmt.Errorf("store %s, key %q: %w", k.Store, key, err)
		}
		o.live, o.gone = v, false
		o.encode = func(a any) ([]byte, error) { return k.Encode(a.(T)) }
	}
	s.changed[string(key)] = struct{}{}
	return o.live.(T), nil
}

// Delete forgets the object for key.
func (k *Object[T]) Delete(c *Context, key []byte) {
	s := c.store(k.Store)
	if o := s.objects[string(key)]; o != nil {
		o.live, o.gone = nil, true
		s.changed[string(key)] = struct{}{}
	}
}

const pageSize = 512

// pageHeader marks changelog records that hold one page of an object. Their key
// is the object's key plus a 4-byte page number; page 0 starts with the total
// length.
const pageHeader = "gokstreams-page"

func split(b []byte, size int) [][]byte {
	if b == nil {
		return nil
	}
	b = append(binary.BigEndian.AppendUint32(nil, uint32(len(b))), b...)
	var out [][]byte
	for len(b) > size {
		out = append(out, b[:size:size])
		b = b[size:]
	}
	return append(out, b)
}

// save writes everything that changed since the last commit.
func (s *store) save(topic string, partition int32, size int, produce func(*kgo.Record)) error {
	for k := range s.changed {
		o := s.objects[k]
		if o == nil {
			produce(&kgo.Record{Topic: topic, Partition: partition, Key: []byte(k), Value: s.kv[k]})
			continue
		}
		var now []byte
		if o.live != nil {
			b, err := o.encode(o.live)
			if err != nil {
				return fmt.Errorf("encode %q for %s: %w", k, topic, err)
			}
			now = append([]byte{}, b...)
		}
		old, cur := split(o.saved, size), split(now, size)
		for i := range max(len(old), len(cur)) {
			r := &kgo.Record{Topic: topic, Partition: partition, Key: binary.BigEndian.AppendUint32([]byte(k), uint32(i)),
				Headers: []kgo.RecordHeader{{Key: pageHeader}}}
			if i < len(cur) {
				if i < len(old) && bytes.Equal(old[i], cur[i]) {
					continue
				}
				r.Value = cur[i]
			}
			produce(r)
		}
		o.saved = now
		if now == nil {
			delete(s.objects, k)
		}
	}
	clear(s.changed)
	return nil
}

// loader rebuilds a store from its changelog.
type loader struct {
	s     *store
	pages map[string]map[uint32][]byte
}

func (l *loader) add(r *kgo.Record) {
	if len(r.Headers) == 1 && r.Headers[0].Key == pageHeader && len(r.Key) >= 4 {
		n := len(r.Key) - 4
		k, page := string(r.Key[:n]), binary.BigEndian.Uint32(r.Key[n:])
		if r.Value == nil {
			delete(l.pages[k], page)
			if len(l.pages[k]) == 0 {
				delete(l.pages, k)
			}
			return
		}
		if l.pages[k] == nil {
			l.pages[k] = map[uint32][]byte{}
		}
		l.pages[k][page] = r.Value
		return
	}
	if r.Value == nil {
		delete(l.s.kv, string(r.Key))
	} else {
		l.s.kv[string(r.Key)] = r.Value
	}
}

func (l *loader) finish() error {
	for k, pages := range l.pages {
		first := pages[0]
		if len(first) < 4 {
			return fmt.Errorf("object %q has no first page", k)
		}
		size := int(binary.BigEndian.Uint32(first))
		b := append(make([]byte, 0, size), first[4:]...)
		for i := uint32(1); len(b) < size; i++ {
			p, ok := pages[i]
			if !ok {
				return fmt.Errorf("object %q lacks page %d", k, i)
			}
			b = append(b, p...)
		}
		if len(b) != size {
			return fmt.Errorf("object %q has %d bytes, want %d", k, len(b), size)
		}
		l.s.objects[k] = &object{saved: b}
	}
	return nil
}
