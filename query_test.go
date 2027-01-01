package gokstreams

import (
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// A View shows what was committed when it was made, and nothing later.
func TestLook(t *testing.T) {
	b := newBench(t, "")
	win := &Windowed[*[]byte]{Object: blob, Size: 100 * time.Millisecond, Every: 50 * time.Millisecond, Grace: time.Second}
	ses := &Sessions[*[]byte]{Object: blob, Gap: 100 * time.Millisecond, Grace: time.Second,
		Merge: func(into, from *[]byte) error { *into = append(*into, *from...); return nil }}
	add := func(_ Window, v *[]byte) error { *v = append(*v, 'x'); return nil }
	rec := func(at int64) *kgo.Record { return &kgo.Record{Timestamp: ms(at), Value: []byte("v")} }
	var got []string
	note := func(w Window, v *[]byte) error {
		got = append(got, fmt.Sprintf("%d-%d:%s", w.Start.UnixMilli(), w.End.UnixMilli(), *v))
		return nil
	}
	view := func() *View {
		v := &View{stores: b.c.t.stores, snap: b.s.d.db.NewSnapshot()}
		t.Cleanup(func() { v.snap.Close() })
		return v
	}
	expect := func(want string) {
		t.Helper()
		if fmt.Sprint(got) != want {
			t.Fatalf("got %v, want %v", got, want)
		}
		got = nil
	}

	b.check(win.Each(b.c, rec(120), []byte("k"), add))
	b.check(win.Each(b.c, rec(160), []byte("k"), add))
	b.check(win.Each(b.c, rec(160), []byte("other"), add))
	b.commit(1 << 20)
	v := view()
	b.check(win.Each(b.c, rec(160), []byte("k"), add))
	b.commit(1 << 20)
	b.check(win.Each(b.c, rec(160), []byte("k"), add)) // not committed
	b.check(win.Look(v, []byte("k"), note))
	expect("[50-150:x 100-200:xx 150-250:x]")
	b.check(win.Look(view(), []byte("k"), note))
	expect("[50-150:x 100-200:xxx 150-250:xx]")

	b = newBench(t, "")
	for _, at := range []int64{1000, 1050, 1300, 1301} {
		b.check(ses.Each(b.c, rec(at), []byte("k"), add))
	}
	b.commit(0)
	b.check(ses.Look(view(), []byte("k"), note))
	expect("[1000-1050:xx 1300-1301:xx]")
}
