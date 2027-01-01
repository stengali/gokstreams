package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/stengali/gokstreams/pattern"
	"github.com/twmb/franz-go/pkg/kgo"
)

// patterns reports three failed logins and then a transfer, without a good login
// before it, and orders that are not paid in time. Whether a record is one of
// these depends on its number.
func patterns(out string) gokstreams.Processor {
	is := func(f func(int64) bool) func(int64, *pattern.Match[int64]) bool {
		return func(v int64, _ *pattern.Match[int64]) bool { return f(v) }
	}
	found := func(what string) func(*gokstreams.Context, []byte, *pattern.Match[int64]) error {
		return func(c *gokstreams.Context, key []byte, m *pattern.Match[int64]) error {
			var b strings.Builder
			fmt.Fprintf(&b, "%s|%s", what, key)
			m.Each(func(_ string, e *pattern.Event[int64]) { fmt.Fprintf(&b, "|%d:%d", e.Time.UnixMilli(), e.Value) })
			c.Emit(out, []byte(b.String()), []byte("found"))
			return nil
		}
	}
	decode := func(b []byte) (int64, error) { return strconv.ParseInt(string(b), 10, 64) }
	theft := &pattern.Detector[int64]{
		Store: "theft", Decode: decode, Grace: job.PatternGrace, Found: found("theft"), Late: late(out),
		Pattern: pattern.Pattern[int64]{
			Steps: []pattern.Step[int64]{
				{Name: "failed", Where: is(job.Failed), Min: 3},
				{Name: "transfer", Where: is(job.Transfer), Without: is(job.LoggedIn)},
			},
			Within: job.PatternWithin,
		},
	}
	unpaid := &pattern.Detector[int64]{
		Store: "unpaid", Decode: decode, Grace: job.PatternGrace, Found: found("unpaid"),
		Pattern: pattern.Pattern[int64]{
			Steps:  []pattern.Step[int64]{{Name: "order", Where: is(job.Order)}},
			Absent: is(job.Payment),
			Within: job.PatternWithin,
		},
	}
	return func(c *gokstreams.Context, r *kgo.Record) error {
		if err := theft.Add(c, r, r.Key); err != nil {
			return err
		}
		return unpaid.Add(c, r, r.Key)
	}
}
