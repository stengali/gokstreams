package gokstreams

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
)

// store is the state of one task under one name. What is committed lives on
// disk; what changed since then is in memory only. Changes go to the changelog
// once per commit, so a key that changes a thousand times between two commits
// costs one record. They go to disk only after the transaction has committed, so
// the disk never holds anything that was taken back.
type store struct {
	d      *disk
	prefix string // of all its keys on disk

	pending map[string][]byte   // plain values changed since the last commit, nil if deleted
	objects map[string]*object  // objects in use, and some kept to save loading them again
	changed map[string]struct{} // objects changed since the last commit
	cached  int                 // bytes of the objects held, roughly

	written []*kgo.Record // sent to the changelog, not on disk yet
	index   any           // what windows derive from the state, built on first use
}

// object is a value kept decoded between records, such as a sketch.
type object struct {
	live   any  // nil until used, and once deleted
	gone   bool // deleted since the last save, so saved no longer counts
	encode func(any) ([]byte, error)
	saved  []byte // what the changelog holds
}

// Keys on disk are the store's prefix, one of these, and the changelog's key.
const (
	plainKey = 'k'
	pageKey  = 'p'
)

func newStore(d *disk, name string) *store {
	return &store{d: d, prefix: string(append([]byte{byte(len(name))}, name...)),
		pending: map[string][]byte{}, objects: map[string]*object{}, changed: map[string]struct{}{}}
}

func (s *store) get(key []byte) []byte {
	if v, ok := s.pending[string(key)]; ok {
		return v
	}
	return s.d.get(s.prefix + string(plainKey) + string(key))
}

// scan calls fn for the plain values with from <= key < to, in order, as they
// are when it is called.
func (s *store) scan(from, to []byte, fn func(k, v []byte) error) error {
	var changed []string
	for k := range s.pending {
		if k >= string(from) && k < string(to) {
			changed = append(changed, k)
		}
	}
	slices.Sort(changed)
	values := make([][]byte, len(changed))
	for i, k := range changed {
		values[i] = s.pending[k]
	}
	next := func() error { // the first of the changed ones
		k, v := changed[0], values[0]
		changed, values = changed[1:], values[1:]
		if v == nil {
			return nil
		}
		return fn([]byte(k), v)
	}
	p := s.prefix + string(plainKey)
	err := s.d.scan(p+string(from), p+string(to), func(k, v []byte) error {
		k = k[len(p):]
		for len(changed) > 0 && changed[0] < string(k) {
			if err := next(); err != nil {
				return err
			}
		}
		if len(changed) > 0 && changed[0] == string(k) {
			return next()
		}
		return fn(bytes.Clone(k), bytes.Clone(v))
	})
	for err == nil && len(changed) > 0 {
		err = next()
	}
	return err
}

// hold and release keep track of the memory that objects take: their bytes twice,
// decoded and as saved, and something for the rest.
func (s *store) hold(key string, saved []byte) *object {
	o := &object{saved: saved}
	s.objects[key] = o
	s.cached += 2*len(saved) + 200
	return o
}

func (s *store) release(key string) {
	s.cached -= 2*len(s.objects[key].saved) + 200
	delete(s.objects, key)
}

// load reads an object's pages from disk, nil if there is none.
func (s *store) load(key string) ([]byte, error) {
	p := s.prefix + string(pageKey) + key
	page := func(i uint32) []byte { return s.d.get(string(binary.BigEndian.AppendUint32([]byte(p), i))) }
	first := page(0)
	if first == nil {
		return nil, s.d.err
	}
	if len(first) < 4 {
		return nil, fmt.Errorf("object %q: broken first page", key)
	}
	size := int(binary.BigEndian.Uint32(first))
	b := append(make([]byte, 0, size), first[4:]...)
	for i := uint32(1); len(b) < size; i++ {
		more := page(i)
		if more == nil {
			return nil, fmt.Errorf("object %q lacks page %d", key, i)
		}
		b = append(b, more...)
	}
	if len(b) != size {
		return nil, fmt.Errorf("object %q has %d bytes, want %d", key, len(b), size)
	}
	return b, nil
}

// objectKeys returns, sorted, the keys from <= key < to that have an object.
func (s *store) objectKeys(from, to string) ([]string, error) {
	found := map[string]bool{}
	p := s.prefix + string(pageKey)
	err := s.d.scan(p+from, p+to, func(k, _ []byte) error {
		if n := len(k) - 4; binary.BigEndian.Uint32(k[n:]) == 0 {
			found[string(k[len(p):n])] = true
		}
		return nil
	})
	for k := range s.changed {
		if k >= from && k < to {
			found[k] = s.objects[k].live != nil
		}
	}
	var keys []string
	for k, there := range found {
		if there {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys, err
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
		saved, err := s.load(string(key))
		if err != nil {
			return none, fmt.Errorf("store %s: %w", k.Store, err)
		}
		o = s.hold(string(key), saved)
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
	o := s.objects[string(key)]
	if o == nil {
		saved, err := s.load(string(key))
		if err != nil {
			s.d.fail(err)
		}
		if saved == nil {
			return
		}
		o = s.hold(string(key), saved)
	}
	o.live, o.gone = nil, true
	s.changed[string(key)] = struct{}{}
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

// save sends everything that changed since the last commit to the changelog.
func (s *store) save(topic string, partition int32, size int, produce func(*kgo.Record)) error {
	send := func(r *kgo.Record) {
		s.written = append(s.written, r)
		produce(r)
	}
	for k, v := range s.pending {
		send(&kgo.Record{Topic: topic, Partition: partition, Key: []byte(k), Value: v})
	}
	for k := range s.changed {
		o := s.objects[k]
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
			send(r)
		}
		s.cached += 2 * (len(now) - len(o.saved))
		o.saved = now
	}
	return nil
}

// diskKey is where a changelog record belongs on disk.
func (s *store) diskKey(r *kgo.Record) string {
	kind := plainKey
	if len(r.Headers) == 1 && r.Headers[0].Key == pageHeader {
		kind = pageKey
	}
	return s.prefix + string(kind) + string(r.Key)
}

// committed moves what save has sent to disk, now that it is certain, and
// keeps at most limit bytes of objects in memory.
func (s *store) committed(topic topicID, limit int) error {
	if len(s.written) > 0 {
		if err := s.d.apply(s, topic, s.written, s.written[len(s.written)-1].Offset+1); err != nil {
			return err
		}
	}
	s.written = nil
	clear(s.pending)
	for k := range s.changed {
		if s.objects[k].live == nil {
			s.release(k)
		}
	}
	clear(s.changed)
	for k := range s.objects {
		if s.cached <= limit {
			break
		}
		s.release(k)
	}
	return nil
}
