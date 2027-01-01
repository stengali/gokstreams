package main

import (
	"fmt"
	"strconv"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// regroup sends every record on under its value, and there totals those per
// value: how often each amount occurred, whoever spent it.
func regroup(out string) (gokstreams.Processor, map[string]gokstreams.Processor) {
	first := func(c *gokstreams.Context, r *kgo.Record) error {
		c.Regroup("by-value", append([]byte("value-"), r.Value...), r.Value)
		return nil
	}
	second := func(c *gokstreams.Context, r *kgo.Record) error {
		v, err := strconv.ParseInt(string(r.Value), 10, 64)
		if err != nil {
			return err
		}
		total := Add(c.Get("totals", r.Key), v)
		c.Put("totals", r.Key, total)
		c.Emit(out, r.Key, total)
		return nil
	}
	return first, map[string]gokstreams.Processor{"by-value": second}
}

// lookUp reports which row of a global table each record met. The table is asked
// by value, so that every worker needs rows from everywhere.
func lookUp(table, out string) gokstreams.Processor {
	return func(c *gokstreams.Context, r *kgo.Record) error {
		row := c.Global(table, append([]byte("value-"), r.Value...))
		c.Emit(out, fmt.Appendf(nil, "%d|%d", r.Partition, r.Offset), fmt.Appendf(nil, "%s,%s", r.Value, row))
		return nil
	}
}
