package main

import (
	"fmt"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

var sketchStores = job.Stores

// sketches keeps one of each sketch per partition.
func sketches(out string) gokstreams.Processor {
	return func(c *gokstreams.Context, r *kgo.Record) error {
		key := fmt.Appendf(nil, "partition-%d", r.Partition)
		var s job.Sketches
		var err error
		if s.D, err = job.Distinct.Get(c, key); err != nil {
			return err
		}
		if s.C, err = job.CountMin.Get(c, key); err != nil {
			return err
		}
		if s.T, err = job.Top.Get(c, key); err != nil {
			return err
		}
		if s.Q, err = job.Quantiles.Get(c, key); err != nil {
			return err
		}
		if err := s.Add(r.Key, r.Value); err != nil {
			return err
		}
		c.EmitAtCommit(out, key, func() ([]byte, error) {
			exact, err := s.Exact()
			if err != nil {
				return nil, err
			}
			p50, p99, err := s.Approx()
			return fmt.Appendf(nil, "%s p50=%.0f p99=%.0f", exact, p50, p99), err
		})
		return nil
	}
}
