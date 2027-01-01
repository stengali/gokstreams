package main

import (
	"fmt"
	"strconv"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// windows counts and sums per key in overlapping windows, sends each window's
// final result once, and reports every record that came too late for a window.
func windows(out string) gokstreams.Processor {
	w := &gokstreams.Windowed[*job.Pair]{
		Object: job.Pairs, Size: job.WindowSize, Every: job.WindowEvery, Grace: job.WindowGrace,
		Closed: func(c *gokstreams.Context, key []byte, w gokstreams.Window, v *job.Pair) error {
			c.Emit(out, fmt.Appendf(nil, "%s|%d", key, w.Start.UnixMilli()), fmt.Appendf(nil, "%d,%d", v.N, v.Sum))
			return nil
		},
		Late: func(c *gokstreams.Context, r *kgo.Record, w gokstreams.Window) {
			c.Emit(out, fmt.Appendf(nil, "late|%d|%d|%d", r.Partition, r.Offset, w.Start.UnixMilli()), r.Key)
		},
	}
	return func(c *gokstreams.Context, r *kgo.Record) error {
		v, err := strconv.ParseInt(string(r.Value), 10, 64)
		if err != nil {
			return err
		}
		return w.Each(c, r, r.Key, func(_ gokstreams.Window, p *job.Pair) error {
			p.N++
			p.Sum += v
			return nil
		})
	}
}
