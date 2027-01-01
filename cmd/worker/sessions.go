package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

func late(out string) func(*gokstreams.Context, *kgo.Record) {
	return func(c *gokstreams.Context, r *kgo.Record) {
		c.Emit(out, fmt.Appendf(nil, "late|%d|%d", r.Partition, r.Offset), r.Key)
	}
}

// sessions counts and sums per key and burst of activity.
func sessions(out string) gokstreams.Processor {
	w := &gokstreams.Sessions[*job.Pair]{
		Object: job.Pairs, Gap: job.SessionGap, Grace: job.SessionGrace,
		Merge: func(into, from *job.Pair) error {
			into.N += from.N
			into.Sum += from.Sum
			return nil
		},
		Closed: func(c *gokstreams.Context, key []byte, w gokstreams.Window, v *job.Pair) error {
			c.Emit(out, fmt.Appendf(nil, "%s|%d|%d", key, w.Start.UnixMilli(), w.End.UnixMilli()), fmt.Appendf(nil, "%d,%d", v.N, v.Sum))
			return nil
		},
		Late: late(out),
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

// sliding counts and sums, per record, what its key did shortly before.
func sliding(out string) gokstreams.Processor {
	w := &gokstreams.Sliding{
		Store: "windows", Size: job.SlidingSize, Grace: job.SlidingGrace,
		Closed: func(c *gokstreams.Context, key []byte, w gokstreams.Window, rs []*kgo.Record) error {
			sum := int64(0)
			for _, r := range rs {
				v, err := strconv.ParseInt(string(r.Value), 10, 64)
				if err != nil {
					return err
				}
				sum += v
			}
			c.Emit(out, fmt.Appendf(nil, "%s|%d", key, w.End.UnixMilli()), fmt.Appendf(nil, "%d,%d", len(rs), sum))
			return nil
		},
		Late: late(out),
	}
	return func(c *gokstreams.Context, r *kgo.Record) error { return w.Each(c, r, r.Key, nil) }
}

// timers reports keys that have gone quiet, by the time in the records, and for
// every record one reminder, by the clock on the wall.
func timers(out string) (gokstreams.Processor, func(*gokstreams.Context, time.Time) error) {
	quiet := &gokstreams.Timers{Store: "quiet", Fire: func(c *gokstreams.Context, key []byte, at time.Time) error {
		c.Emit(out, fmt.Appendf(nil, "%s|%d", key, at.UnixMilli()), []byte("quiet"))
		return nil
	}}
	wall := &gokstreams.Timers{Store: "wall", Fire: func(c *gokstreams.Context, key []byte, at time.Time) error {
		c.Emit(out, key, []byte("reminder"))
		return nil
	}}
	return func(c *gokstreams.Context, r *kgo.Record) error {
		if err := quiet.Advance(c, r.Timestamp); err != nil {
			return err
		}
		quiet.Set(c, r.Key, r.Timestamp.Add(job.QuietFor))
		wall.Set(c, fmt.Appendf(nil, "%d|%d", r.Partition, r.Offset), time.Now().Add(time.Second))
		return nil
	}, wall.Advance
}

// expiring counts the records of a key until it has been quiet for a while.
func expiring(out string) gokstreams.Processor {
	counts := &gokstreams.Expiring{Store: "bursts", After: job.QuietFor, Expired: func(c *gokstreams.Context, key, value []byte) error {
		c.Emit(out, key, value)
		return nil
	}}
	return func(c *gokstreams.Context, r *kgo.Record) error {
		if err := counts.Advance(c, r.Timestamp); err != nil {
			return err
		}
		n, _ := strconv.Atoi(string(counts.Get(c, r.Key)))
		counts.Put(c, r.Key, strconv.AppendInt(nil, int64(n+1), 10))
		return nil
	}
}

// slowly stands in for a question to another service before each record.
func slowly(process gokstreams.Processor) gokstreams.Processor {
	return func(c *gokstreams.Context, r *kgo.Record) error {
		gokstreams.Async(c, r, func(ctx context.Context) (int, error) {
			select {
			case <-time.After(time.Duration(rand.IntN(20)) * time.Millisecond):
			case <-ctx.Done():
			}
			return 0, ctx.Err()
		}, func(c *gokstreams.Context, _ int, err error) error {
			if err != nil {
				return err
			}
			return process(c, r)
		})
		return nil
	}
}
