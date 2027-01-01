// Package sketch offers answers that are approximate but small: how many
// different users, how often this item, which items most, and what a typical or
// extreme value is, without keeping every record.
//
// The algorithms are those of Apache DataSketches. What this package adds is
// that their state is saved, recovered and counted exactly once like any other
// gokstreams state. That matters most for CountMin, Top and Quantiles: seeing a
// record twice after a crash would silently raise their counts.
//
// Every kind can merge, so results of several partitions, or of several short
// windows, can be combined later.
package sketch

import (
	"bytes"
	"cmp"

	"github.com/apache/datasketches-go/common"
	"github.com/apache/datasketches-go/count"
	"github.com/apache/datasketches-go/frequencies"
	"github.com/apache/datasketches-go/hll"
	"github.com/apache/datasketches-go/kll"
	"github.com/stengali/gokstreams"
)

// Distinct estimates how many different items were added (HyperLogLog).
type Distinct struct{ s hll.HllSketch }

// NewDistinct keeps one Distinct per key in store. Precision goes from 4 to 21;
// 12 takes about 2 KB per key with a typical error near 1.6%, and each step up
// doubles the size and divides the error by about 1.4. Few items take far less.
func NewDistinct(store string, precision int) *gokstreams.Object[*Distinct] {
	return &gokstreams.Object[*Distinct]{
		Store: store,
		New: func() (*Distinct, error) {
			s, err := hll.NewHllSketch(precision, hll.TgtHllTypeHll4)
			return &Distinct{s}, err
		},
		Encode: func(d *Distinct) ([]byte, error) { return d.s.ToCompactSlice() },
		Decode: func(b []byte) (*Distinct, error) {
			s, err := hll.NewHllSketchFromSlice(b, true)
			return &Distinct{s}, err
		},
	}
}

func (d *Distinct) Add(item []byte) error { return d.s.UpdateSlice(item) }

func (d *Distinct) Estimate() (float64, error) { return d.s.GetEstimate() }

// Range returns bounds that hold the true number about 95% of the time.
func (d *Distinct) Range() (low, high float64, err error) {
	if low, err = d.s.GetLowerBound(2); err != nil {
		return
	}
	high, err = d.s.GetUpperBound(2)
	return
}

// Merge adds everything other has seen.
func (d *Distinct) Merge(other *Distinct) error {
	u, err := hll.NewUnion(max(d.s.GetLgConfigK(), other.s.GetLgConfigK()))
	if err != nil {
		return err
	}
	if err := u.UpdateSketch(d.s); err != nil {
		return err
	}
	if err := u.UpdateSketch(other.s); err != nil {
		return err
	}
	s, err := u.GetResult(hll.TgtHllTypeHll4)
	if err != nil {
		return err
	}
	d.s = s
	return nil
}

// CountMin estimates how often each item was added. It can say too much but
// never too little.
type CountMin struct{ s *count.CountMinSketch }

const seed = 9001

// NewCountMin keeps one CountMin per key in store, of rows x width counters of
// 8 bytes. An estimate is too high by at most 2.72/width of everything added,
// with a chance of being worse of about 1 in 2.72^rows. 4 rows of 2048 take 64 KB.
func NewCountMin(store string, rows int8, width int32) *gokstreams.Object[*CountMin] {
	return &gokstreams.Object[*CountMin]{
		Store: store,
		New: func() (*CountMin, error) {
			s, err := count.NewCountMinSketch(rows, width, seed)
			return &CountMin{s}, err
		},
		Encode: func(c *CountMin) ([]byte, error) {
			var b bytes.Buffer
			err := c.s.Serialize(&b)
			return b.Bytes(), err
		},
		Decode: func(b []byte) (*CountMin, error) {
			s, err := count.NewCountMinSketchFromSlice(b, seed)
			return &CountMin{s}, err
		},
	}
}

func (c *CountMin) Add(item []byte, n int64) error { return c.s.Update(item, n) }

func (c *CountMin) Estimate(item []byte) int64 { return c.s.GetEstimate(item) }

// Total is the exact sum of everything added.
func (c *CountMin) Total() int64 { return c.s.GetTotalWeight() }

// Merge adds other, which must have the same rows and width.
func (c *CountMin) Merge(other *CountMin) error { return c.s.Merge(other.s) }

// Top finds the items added most often.
type Top struct {
	s *frequencies.ItemsSketch[string]
}

// NewTop keeps one Top per key in store. Slots is a power of two, at least 8.
// Any item that makes up more than about 3.5/slots of all records is found.
func NewTop(store string, slots int) *gokstreams.Object[*Top] {
	h, sd := common.ItemSketchStringHasher{}, common.ItemSketchStringSerDe{}
	return &gokstreams.Object[*Top]{
		Store: store,
		New: func() (*Top, error) {
			s, err := frequencies.NewFrequencyItemsSketchWithMaxMapSize[string](slots, h, sd)
			return &Top{s}, err
		},
		Encode: func(t *Top) ([]byte, error) { return t.s.ToSlice() },
		Decode: func(b []byte) (*Top, error) {
			s, err := frequencies.NewFrequencyItemsSketchFromSlice[string](b, h, sd)
			return &Top{s}, err
		},
	}
}

func (t *Top) Add(item string) error { return t.s.Update(item) }

// Item is an entry of a top list. Its true count is between Low and High.
type Item struct {
	Item      string
	Low, High int64
}

// Items returns up to n items, most frequent first.
func (t *Top) Items(n int) ([]Item, error) {
	rows, err := t.s.GetFrequentItems(frequencies.ErrorTypeEnum.NoFalseNegatives)
	if err != nil {
		return nil, err
	}
	var out []Item
	for _, r := range rows[:min(n, len(rows))] {
		out = append(out, Item{r.GetItem(), r.GetLowerBound(), r.GetUpperBound()})
	}
	return out, nil
}

// Total is the exact number of records added.
func (t *Top) Total() int64 { return t.s.GetStreamLength() }

func (t *Top) Merge(other *Top) error {
	s, err := t.s.Merge(other.s)
	if err == nil {
		t.s = s
	}
	return err
}

// Quantiles estimates the median, the 99th percentile and so on (KLL).
type Quantiles struct{ s *kll.ItemsSketch[float64] }

// NewQuantiles keeps one Quantiles per key in store. With the usual accuracy of
// 200, asking for the 99% value gives one that is really between the 97.7% and
// the 100% value, in about 5 KB.
func NewQuantiles(store string, accuracy uint16) *gokstreams.Object[*Quantiles] {
	less := func(a, b float64) bool { return cmp.Less(a, b) }
	sd := common.ItemSketchDoubleSerDe{}
	return &gokstreams.Object[*Quantiles]{
		Store: store,
		New: func() (*Quantiles, error) {
			s, err := kll.NewKllItemsSketch[float64](accuracy, 8, less, sd)
			return &Quantiles{s}, err
		},
		Encode: func(q *Quantiles) ([]byte, error) { return q.s.ToSlice() },
		Decode: func(b []byte) (*Quantiles, error) {
			s, err := kll.NewKllItemsSketchFromSlice[float64](b, less, sd)
			return &Quantiles{s}, err
		},
	}
}

func (q *Quantiles) Add(v float64) { q.s.Update(v) }

// At returns the value below which the given share (0 to 1) of all values lies.
func (q *Quantiles) At(share float64) (float64, error) { return q.s.GetQuantile(share, true) }

// Total is the exact number of values added.
func (q *Quantiles) Total() uint64 { return q.s.GetN() }

func (q *Quantiles) Merge(other *Quantiles) { q.s.Merge(other.s) }
