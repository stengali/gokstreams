package gokstreams

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

// bench is a store with a pretend changelog, compacted as Kafka does it.
type bench struct {
	t         testing.TB
	cfg       *Config
	s         *store
	c         *Context
	changelog map[string]*kgo.Record
	next      int64
	written   int
}

func newBench(t testing.TB, dir string) *bench {
	b := &bench{t: t, cfg: &Config{StateDir: dir, App: "test", cache: pebble.NewCache(64 << 20)}, changelog: map[string]*kgo.Record{}}
	b.open()
	return b
}

func (b *bench) check(err error) {
	b.t.Helper()
	if err != nil {
		b.t.Fatal(err)
	}
}

// open starts from what is on disk and reads the rest of the changelog.
func (b *bench) open() {
	d, err := openDisk(b.cfg, 0, 1)
	b.check(err)
	b.s = newStore(d, "s")
	b.c = &Context{t: &task{stores: map[string]*store{"s": b.s}}}
	from, err := d.upTo(b.s, topicID{1}, b.next)
	b.check(err)
	rs := slices.SortedFunc(maps.Values(b.changelog), func(x, y *kgo.Record) int { return int(x.Offset - y.Offset) })
	rs = slices.DeleteFunc(rs, func(r *kgo.Record) bool { return r.Offset < from })
	b.check(d.apply(b.s, topicID{1}, rs, b.next))
}

func (b *bench) send() {
	b.written = 0
	b.check(b.s.save("t", 0, pageSize, func(r *kgo.Record) {
		r.Offset = b.next
		b.next++
		b.written++
		b.changelog[b.s.diskKey(r)] = r
	}))
}

func (b *bench) commit(cache int) {
	b.send()
	b.check(b.s.committed(topicID{1}, cache))
	b.check(b.s.d.err)
}

var blob = &Object[*[]byte]{
	Store:  "s",
	New:    func() (*[]byte, error) { return &[]byte{}, nil },
	Encode: func(b *[]byte) ([]byte, error) { return slices.Clone(*b), nil },
	Decode: func(b []byte) (*[]byte, error) { c := slices.Clone(b); return &c, nil },
}

// Changes, grows, shrinks and deletes values and objects at random, with almost
// no cache, and keeps comparing with plain maps. Between commits it sometimes
// closes the disk properly, sometimes loses it, and sometimes loses only the
// last commit, as when a process dies between Kafka's commit and ours.
func TestStateSurvivesRestarts(t *testing.T) {
	dir := t.TempDir()
	b := newBench(t, dir)
	objects, plain := map[string]string{}, map[string]string{}
	rng := rand.New(rand.NewPCG(1, 2))
	key := func() []byte {
		return []byte([]string{"", "a", "a\x00\x00\x00\x00", "b", "key with more"}[rng.IntN(5)])
	}
	for round := range 1500 {
		for range 1 + rng.IntN(5) {
			k := key()
			switch rng.IntN(7) {
			case 0:
				blob.Delete(b.c, k)
				delete(objects, string(k))
			case 1:
				b.c.Put("s", append([]byte("plain"), k...), nil)
				delete(plain, "plain"+string(k))
			case 2, 3:
				v := make([]byte, rng.IntN(3)) // often empty, which is not the same as absent
				b.c.Put("s", append([]byte("plain"), k...), v)
				plain["plain"+string(k)] = string(v)
			default:
				o, err := blob.Get(b.c, k)
				b.check(err)
				if string(*o) != objects[string(k)] {
					t.Fatalf("round %d: %q holds %d bytes, want %d", round, k, len(*o), len(objects[string(k)]))
				}
				if rng.IntN(3) == 0 || len(*o) == 0 {
					*o = make([]byte, rng.IntN(4*pageSize))
				} else {
					(*o)[rng.IntN(len(*o))]++
				}
				objects[string(k)] = string(*o)
			}
		}
		compare := func(when string) {
			t.Helper()
			got := map[string]string{}
			last := ""
			b.check(b.c.Range("s", nil, []byte{0xff}, func(k, v []byte) error {
				if string(k) <= last {
					t.Fatalf("round %d %s: %q after %q", round, when, k, last)
				}
				last = string(k)
				got[last] = string(v)
				return nil
			}))
			if !maps.Equal(got, plain) {
				t.Fatalf("round %d %s: plain values %q, want %q", round, when, got, plain)
			}
			for k := range plain {
				if b.c.Get("s", []byte(k)) == nil {
					t.Fatalf("round %d %s: %q is absent", round, when, k)
				}
			}
			keys, err := b.s.objectKeys("", "\xff")
			b.check(err)
			if want := slices.Sorted(maps.Keys(objects)); !slices.Equal(keys, want) {
				t.Fatalf("round %d %s: objects %q, want %q", round, when, keys, want)
			}
		}
		compare("before commit")
		switch rng.IntN(8) {
		case 0:
			b.commit(0)
			b.s.d.close()
			b.open()
		case 1:
			b.commit(0)
			b.s.d.close()
			b.cfg.StateDir = t.TempDir()
			b.open()
		case 2:
			b.send()
			b.s.d.close()
			b.open()
		default:
			b.commit(rng.IntN(3) * 2000)
		}
		compare("after commit")
	}
	b.s.d.close()
}

// A local copy must not be continued if it belongs to another topic of the same
// name, claims to be ahead of Kafka, or is so old that deletions may be missed.
func TestUselessDiskIsEmptied(t *testing.T) {
	b := newBench(t, t.TempDir())
	b.c.Put("s", []byte("k"), []byte("v"))
	b.commit(0)
	for what, c := range map[string]struct {
		id   topicID
		end  int64
		want int64
	}{
		"same":  {topicID{1}, 5, 1},
		"ahead": {topicID{1}, 0, 0},
		"other": {topicID{2}, 5, 0},
	} {
		b.check(b.s.d.apply(b.s, topicID{1}, []*kgo.Record{{Key: []byte("k"), Value: []byte("v")}}, 1))
		from, err := b.s.d.upTo(b.s, c.id, c.end)
		b.check(err)
		if kept := b.s.get([]byte("k")) != nil; from != c.want || kept != (c.want > 0) {
			t.Errorf("%s: continues at %d, kept the data: %v", what, from, kept)
		}
	}
	b.s.d.close()
}

func TestOnePageForASmallChange(t *testing.T) {
	b := newBench(t, "")
	o, err := blob.Get(b.c, []byte("k"))
	b.check(err)
	*o = make([]byte, 64<<10)
	b.commit(1 << 20)
	if b.written != 129 { // 64 KB plus the 4-byte length
		t.Fatalf("first save wrote %d pages", b.written)
	}
	o, err = blob.Get(b.c, []byte("k"))
	b.check(err)
	(*o)[30000]++
	b.commit(0)
	if b.written != 1 {
		t.Fatalf("one changed byte wrote %d pages", b.written)
	}
	b.commit(0)
	if b.written != 0 {
		t.Fatalf("no change wrote %d pages", b.written)
	}
	if len(b.s.objects) != 0 || b.s.cached != 0 {
		t.Fatalf("no cache allowed, but %d objects, %d bytes", len(b.s.objects), b.s.cached)
	}
	o, err = blob.Get(b.c, []byte("k"))
	b.check(err)
	if len(*o) != 64<<10 || (*o)[30000] != 1 || bytes.Count(*o, []byte{0}) != 64<<10-1 {
		t.Fatal("the object came back different")
	}
}

func BenchmarkTotals(b *testing.B) {
	for _, keys := range []int{1000, 1000000} {
		b.Run(fmt.Sprint(keys, " keys"), func(b *testing.B) {
			x := newBench(b, b.TempDir())
			x.changelog = nil
			for i := range b.N {
				k := fmt.Appendf(nil, "key-%d", rand.IntN(keys))
				old := x.c.Get("s", k)
				x.c.Put("s", k, append(old[:0:0], "12,34567,8901234567"...))
				if i%2000 == 0 {
					b.StopTimer()
					x.s.save("t", 0, pageSize, func(r *kgo.Record) { r.Offset = x.next; x.next++ })
					b.StartTimer()
					x.check(x.s.committed(topicID{1}, 0))
				}
			}
		})
	}
}

// Pebble takes write buffers out of the cache. With a fixed size, a few
// partitions left none of it, and a long run slowed down about four times.
func TestWriteBuffersLeaveACache(t *testing.T) {
	for _, tasks := range []int{1, 2, 6, 30} {
		cfg := &Config{CacheBytes: 64 << 20, Workers: 2}
		if used := 3 * int64(tasks) * 2 * int64(writeBuffer(cfg, tasks)); used > cfg.CacheBytes/2 {
			t.Errorf("%d tasks: buffers take %d of %d bytes", tasks, used, cfg.CacheBytes)
		}
	}
}
