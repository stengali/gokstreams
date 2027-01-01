// Package job holds what the worker and the chaos checker must agree on.
package job

import (
	"fmt"
	"hash/crc32"
	"math"
	"strconv"

	"github.com/stengali/gokstreams/sketch"
)

var (
	Distinct  = sketch.NewDistinct("distinct", 12)
	CountMin  = sketch.NewCountMin("countmin", 4, 2048)
	Top       = sketch.NewTop("top", 256)
	Quantiles = sketch.NewQuantiles("quantiles", 200)
	Stores    = []string{Distinct.Store, CountMin.Store, Top.Store, Quantiles.Store}
)

// Sketches is one of each kind.
type Sketches struct {
	D *sketch.Distinct
	C *sketch.CountMin
	T *sketch.Top
	Q *sketch.Quantiles
}

func (s *Sketches) Add(key, value []byte) error {
	v, err := strconv.ParseInt(string(value), 10, 64)
	if err != nil {
		return err
	}
	if err := s.D.Add(append(append([]byte{}, key...), value...)); err != nil {
		return err
	}
	if err := s.C.Add(key, 1); err != nil {
		return err
	}
	// Cubing makes a few items clearly more frequent than the rest.
	if err := s.T.Add(fmt.Sprint("item-", v*v*v/1_000_000)); err != nil {
		return err
	}
	s.Q.Add(float64(v))
	return nil
}

// Exact is the part that depends only on the input, not on chance: it must be
// the same with and without crashes, down to the last bit of the two sketches
// whose saved form is fixed by their input.
func (s *Sketches) Exact() (string, error) {
	d, err := Distinct.Encode(s.D)
	if err != nil {
		return "", err
	}
	c, err := CountMin.Encode(s.C)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("distinct=%08x countmin=%08x top=%d quantiles=%d",
		crc32.ChecksumIEEE(d), crc32.ChecksumIEEE(c), s.T.Total(), s.Q.Total()), nil
}

// Approx is the median and the 99% value, which the sketch picks with some luck.
func (s *Sketches) Approx() (p50, p99 float64, err error) {
	if p50, err = s.Q.At(0.5); err != nil {
		return math.NaN(), math.NaN(), err
	}
	p99, err = s.Q.At(0.99)
	return
}
