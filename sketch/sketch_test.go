package sketch

import (
	"bytes"
	"fmt"
	"math"
	"testing"

	"github.com/stengali/gokstreams"
)

// fill splits the same input over two sketches, merges them, and also saves and
// loads the first one halfway.
func fill[T any](t *testing.T, k *gokstreams.Object[T], add func(T, int), merge func(a, b T)) T {
	t.Helper()
	a, err := k.New()
	if err != nil {
		t.Fatal(err)
	}
	b, err := k.New()
	if err != nil {
		t.Fatal(err)
	}
	for i := range 50000 {
		add(a, i)
		if i%7 == 0 {
			saved, err := k.Encode(a)
			if err != nil {
				t.Fatal(err)
			}
			if i%4900 == 0 {
				if a, err = k.Decode(saved); err != nil {
					t.Fatal(err)
				}
				again, err := k.Encode(a)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(saved, again) {
					t.Fatalf("after %d records a saved and loaded sketch saves differently", i+1)
				}
			}
		}
	}
	for i := 50000; i < 100000; i++ {
		add(b, i)
	}
	merge(a, b)
	return a
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestDistinct(t *testing.T) {
	// 40,000 different items, every one of them seen more than once
	d := fill(t, NewDistinct("s", 12), func(d *Distinct, i int) { must(t, d.Add(fmt.Append(nil, "u", i%40000))) },
		func(a, b *Distinct) { must(t, a.Merge(b)) })
	e, err := d.Estimate()
	must(t, err)
	if math.Abs(e-40000)/40000 > 0.05 {
		t.Errorf("estimate %.0f, want about 40000", e)
	}
}

func TestCountMin(t *testing.T) {
	c := fill(t, NewCountMin("s", 4, 2048), func(c *CountMin, i int) { must(t, c.Add(fmt.Append(nil, "u", i%5000), 1)) },
		func(a, b *CountMin) { must(t, a.Merge(b)) })
	if c.Total() != 100000 {
		t.Errorf("total %d", c.Total())
	}
	tooHigh := 0
	for i := range 5000 {
		e := c.Estimate(fmt.Append(nil, "u", i))
		if e < 20 {
			t.Fatalf("u%d: estimate %d is below the true 20", i, e)
		}
		if float64(e-20) > 2.72/2048*100000 {
			tooHigh++
		}
	}
	if tooHigh > 5000/50 { // promised: 1 in 2.72^4 = 55, give or take
		t.Errorf("%d of 5000 estimates are worse than promised", tooHigh)
	}
}

func TestTop(t *testing.T) {
	// "hot-j" makes up (5-j)% of the records, the rest are all different
	top := fill(t, NewTop("s", 1024), func(s *Top, i int) {
		item := fmt.Sprint("cold-", i)
		for j, upTo := range []int{5, 9, 12, 14} {
			if i%100 < upTo {
				item = fmt.Sprint("hot-", j)
				break
			}
		}
		must(t, s.Add(item))
	}, func(a, b *Top) { must(t, a.Merge(b)) })
	if top.Total() != 100000 {
		t.Errorf("total %d", top.Total())
	}
	items, err := top.Items(4)
	must(t, err)
	if len(items) != 4 {
		t.Fatalf("found %v", items)
	}
	for j, want := range []int64{5000, 4000, 3000, 2000} {
		if it := items[j]; it.Item != fmt.Sprint("hot-", j) || it.Low > want || it.High < want {
			t.Errorf("place %d: %+v, want hot-%d with %d", j+1, it, j, want)
		}
	}
}

func TestQuantiles(t *testing.T) {
	q := fill(t, NewQuantiles("s", 200), func(q *Quantiles, i int) { q.Add(float64(i * 7919 % 100000)) },
		func(a, b *Quantiles) { a.Merge(b) })
	if q.Total() != 100000 {
		t.Errorf("total %d", q.Total())
	}
	t.Logf("promised error %.4f", q.s.GetNormalizedRankError(false))
	for _, share := range []float64{0.01, 0.5, 0.99} {
		v, err := q.At(share)
		must(t, err)
		if math.Abs(v/100000-share) > 0.03 {
			t.Errorf("At(%v) = %v", share, v)
		}
	}
}
