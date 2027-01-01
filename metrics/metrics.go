// Package metrics tells Prometheus how a gokstreams App is doing.
package metrics

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stengali/gokstreams"
)

type collector struct{ app *gokstreams.App }

// New returns a collector to register with Prometheus. If a process has several
// Apps, wrap it with prometheus.WrapRegistererWith and a label for each.
func New(app *gokstreams.App) prometheus.Collector { return collector{app} }

func desc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc("gokstreams_"+name, help, labels, nil)
}

var (
	processed   = desc("records_processed_total", "Input records processed, including work that was done again.")
	emitted     = desc("results_emitted_total", "Results sent, including work that was done again.")
	commits     = desc("commits_total", "Transactions committed.")
	commitTime  = desc("commit_seconds_total", "Time spent on commits.")
	deadLetters = desc("dead_letters_total", "Records put aside because they could not be processed.")
	failures    = desc("worker_failures_total", "Times that a worker had to start over.")
	restored    = desc("state_changes_restored_total", "State changes read back from Kafka.")
	restoring   = desc("partitions_restoring", "Partitions whose state is being read back.")
	running     = desc("partitions_running", "Partitions that this process works on.")
	behind      = desc("records_behind", "Input records still to be read.", "partition")
	disk        = desc("state_disk_bytes", "Size of the local state.", "partition")
)

func (c collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{processed, emitted, commits, commitTime, deadLetters, failures, restored, restoring, running, behind, disk} {
		ch <- d
	}
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	s := c.app.Stats()
	count := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v)
	}
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	count(processed, float64(s.Processed))
	count(emitted, float64(s.Emitted))
	count(commits, float64(s.Commits))
	count(commitTime, s.CommitTime.Seconds())
	count(deadLetters, float64(s.DeadLetters))
	count(failures, float64(s.Failures))
	count(restored, float64(s.Restored))
	gauge(restoring, float64(s.Restoring))
	gauge(running, float64(len(s.Partitions)))
	for _, p := range s.Partitions {
		gauge(behind, float64(p.Behind), strconv.Itoa(int(p.Partition)))
		gauge(disk, float64(p.DiskBytes), strconv.Itoa(int(p.Partition)))
	}
}
