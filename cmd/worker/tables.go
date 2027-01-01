package main

import (
	"fmt"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// joinTables treats the two topics as tables. Some numbers stand for a deletion,
// and with foreign, each left row names a right one by its number.
func joinTables(left, right, out string, foreign bool) (gokstreams.Processor, map[string]gokstreams.Processor) {
	changed := func(c *gokstreams.Context, key, l, r []byte) error {
		if l == nil && r == nil {
			c.Emit(out, key, nil)
			return nil
		}
		c.Emit(out, key, fmt.Appendf(nil, "%s,%s", l, r))
		return nil
	}
	process, steps := (&gokstreams.JoinTables{Left: left, Right: right, Store: "tables", KeepLeft: true, KeepRight: true, Changed: changed}).Process, map[string]gokstreams.Processor(nil)
	if foreign {
		j := &gokstreams.JoinForeign{Name: "foreign", Left: left, Right: right, Store: "tables", Changed: changed,
			Key: func(_, v []byte) ([]byte, error) { return []byte("key-" + string(v)), nil }}
		process, steps = j.Process, j.Steps()
	}
	return func(c *gokstreams.Context, r *kgo.Record) error {
		if job.Deleted(r.Value) {
			d := *r
			d.Value = nil
			r = &d
		}
		return process(c, r)
	}, steps
}
