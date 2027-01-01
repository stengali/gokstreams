package main

import (
	"fmt"
	"strconv"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// letters is totals, except that it finds out that a record is bad only after it
// has changed the state and sent a result.
func letters(out string) gokstreams.Processor {
	return func(c *gokstreams.Context, r *kgo.Record) error {
		v, err := strconv.ParseInt(string(r.Value), 10, 64)
		if err != nil {
			return err
		}
		total := Add(c.Get("totals", r.Key), v)
		c.Put("totals", r.Key, total)
		c.Emit(out, r.Key, total)
		switch {
		case v < 3:
			return fmt.Errorf("%d is too little", v)
		case v < 5:
			panic("still too little")
		}
		return nil
	}
}
