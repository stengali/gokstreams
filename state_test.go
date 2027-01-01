package gokstreams

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Changes, grows, shrinks and deletes objects at random, reloading the store
// from a compacted changelog after every save.
func TestPagesSurviveReload(t *testing.T) {
	kind := &Object[*[]byte]{
		Store:  "s",
		New:    func() (*[]byte, error) { return &[]byte{}, nil },
		Encode: func(b *[]byte) ([]byte, error) { return slices.Clone(*b), nil },
		Decode: func(b []byte) (*[]byte, error) { c := slices.Clone(b); return &c, nil },
	}
	changelog := map[string]*kgo.Record{}
	want := map[string][]byte{}
	s := newStore()
	rng := rand.New(rand.NewPCG(1, 2))
	for round := range 3000 {
		c := &Context{t: &task{stores: map[string]*store{"s": s}}}
		for range 1 + rng.IntN(3) {
			key := []string{"", "a", "b", "key with more"}[rng.IntN(4)]
			if rng.IntN(6) == 0 {
				kind.Delete(c, []byte(key))
				delete(want, key)
				continue
			}
			b, err := kind.Get(c, []byte(key))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(*b, want[key]) {
				t.Fatalf("round %d: %q holds %d bytes, want %d", round, key, len(*b), len(want[key]))
			}
			if rng.IntN(3) == 0 || len(*b) == 0 {
				*b = make([]byte, rng.IntN(4*pageSize))
			} else {
				(*b)[rng.IntN(len(*b))]++
			}
			want[key] = slices.Clone(*b)
		}
		written := 0
		if err := s.save("t", 0, pageSize, func(r *kgo.Record) {
			written++
			if r.Value == nil {
				delete(changelog, string(r.Key))
			} else {
				changelog[string(r.Key)] = r
			}
		}); err != nil {
			t.Fatal(err)
		}
		if written > 3*6 {
			t.Fatalf("round %d wrote %d records", round, written)
		}
		l := &loader{newStore(), map[string]map[uint32][]byte{}}
		for _, r := range changelog {
			l.add(r)
		}
		if err := l.finish(); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		s = l.s
		if len(s.objects) != len(want) {
			t.Fatalf("round %d: %d objects, want %d", round, len(s.objects), len(want))
		}
	}
}

func TestOnePageForASmallChange(t *testing.T) {
	kind := &Object[[]byte]{
		Store:  "s",
		New:    func() ([]byte, error) { return make([]byte, 64<<10), nil },
		Encode: func(b []byte) ([]byte, error) { return b, nil },
		Decode: func(b []byte) ([]byte, error) { return b, nil },
	}
	s := newStore()
	c := &Context{t: &task{stores: map[string]*store{"s": s}}}
	written := 0
	save := func() {
		written = 0
		if err := s.save("t", 0, pageSize, func(*kgo.Record) { written++ }); err != nil {
			t.Fatal(err)
		}
	}
	kind.Get(c, []byte("k"))
	save()
	if written != 129 { // 64 KB plus the 4-byte length
		t.Fatalf("first save wrote %d pages", written)
	}
	b, _ := kind.Get(c, []byte("k"))
	b[30000]++
	save()
	if written != 1 {
		t.Fatalf("one changed byte wrote %d pages", written)
	}
	save()
	if written != 0 {
		t.Fatalf("no change wrote %d pages", written)
	}
}
