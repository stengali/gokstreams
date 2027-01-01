package gokstreams

import (
	"sync/atomic"
	"time"
)

type stats struct {
	processed, emitted, commits, commitNanos, deadLetters, failures, restored, restoring atomic.Int64
}

// Stats is how an App is doing. Counts begin when the process starts, and
// include work that was undone and done again.
type Stats struct {
	Processed   int64         // records
	Emitted     int64         // results
	Commits     int64         // transactions
	CommitTime  time.Duration // spent on them in total
	DeadLetters int64         // records put aside
	Failures    int64         // times that a worker had to start over
	Restored    int64         // state changes read back from Kafka
	Restoring   int64         // partitions whose state is being read back now
	Partitions  []PartitionStats
}

// PartitionStats is for a partition that this process has.
type PartitionStats struct {
	Partition int32
	Behind    int64 // records still to be read, of all inputs, as far as known
	DiskBytes int64
}

// Stats can be called at any time. The package metrics offers the same to
// Prometheus.
func (a *App) Stats() Stats {
	s := &a.stats
	out := Stats{
		Processed: s.processed.Load(), Emitted: s.emitted.Load(), Commits: s.commits.Load(), CommitTime: time.Duration(s.commitNanos.Load()),
		DeadLetters: s.deadLetters.Load(), Failures: s.failures.Load(), Restored: s.restored.Load(), Restoring: s.restoring.Load(),
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	for p, t := range a.tasks {
		out.Partitions = append(out.Partitions, PartitionStats{Partition: p, Behind: t.behind.Load(), DiskBytes: int64(t.disk.db.Metrics().DiskSpaceUsage())})
	}
	return out
}

// measure notes how far behind a task is.
func (t *task) measure() {
	n := int64(0)
	for topic, end := range t.ends {
		n += max(0, end-max(t.next[topic], 0))
	}
	t.behind.Store(n)
}
