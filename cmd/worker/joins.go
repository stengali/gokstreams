package main

import (
	"fmt"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// joinStreams reports each pair by the offsets of its two records, and
// with outer also each record without a partner.
func joinStreams(left, right, out string, outer bool) gokstreams.Processor {
	j := &gokstreams.JoinStreams{Left: left, Right: right, Store: "waiting", Within: job.JoinWithin, Grace: job.JoinGrace,
		Join: func(c *gokstreams.Context, l, r *kgo.Record) error {
			c.Emit(out, fmt.Appendf(nil, "%d|%d|%d", l.Partition, l.Offset, r.Offset), fmt.Appendf(nil, "%s,%s", l.Value, r.Value))
			return nil
		},
		Late: func(c *gokstreams.Context, r *kgo.Record) error { // does not happen in the short tests
			c.Emit(out, fmt.Appendf(nil, "late|%s|%d|%d", r.Topic, r.Partition, r.Offset), r.Key)
			return nil
		}}
	if outer {
		j.Unmatched = func(c *gokstreams.Context, r *kgo.Record) error {
			name := fmt.Appendf(nil, "%d|%d|-", r.Partition, r.Offset)
			if r.Topic == right {
				name = fmt.Appendf(nil, "%d|-|%d", r.Partition, r.Offset)
			}
			c.Emit(out, name, r.Value)
			return nil
		}
	}
	return j.Process
}

// joinTable reports which table row each record met.
func joinTable(stream, table, out string) gokstreams.Processor {
	return gokstreams.JoinTable(stream, table, "table", func(c *gokstreams.Context, r *kgo.Record, row []byte) error {
		c.Emit(out, fmt.Appendf(nil, "%d|%d", r.Partition, r.Offset), fmt.Appendf(nil, "%s,%s", r.Value, row))
		return nil
	})
}
