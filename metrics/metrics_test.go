package metrics_test

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMetrics(t *testing.T) {
	tt, err := gokstreams.NewTester(gokstreams.Config{App: "a", Inputs: []string{"in"}, Process: func(c *gokstreams.Context, r *kgo.Record) error {
		c.Emit("out", r.Key, r.Value)
		c.Emit("out", r.Key, r.Value)
		return nil
	}}, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer tt.Close()
	for range 5 {
		if err := tt.Send(&kgo.Record{Topic: "in", Key: []byte("k")}); err != nil {
			t.Fatal(err)
		}
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(metrics.New(tt.App()))
	all, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, f := range all {
		for _, m := range f.Metric {
			got[f.GetName()] += m.GetCounter().GetValue() + m.GetGauge().GetValue()
		}
	}
	for name, want := range map[string]float64{"gokstreams_records_processed_total": 5, "gokstreams_results_emitted_total": 10, "gokstreams_partitions_running": 3} {
		if got[name] != want {
			t.Errorf("%s is %v, want %v", name, got[name], want)
		}
	}
	if len(got) != 11 {
		t.Errorf("%d metrics: %v", len(got), got)
	}
}
