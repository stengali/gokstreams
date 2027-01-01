package main

import (
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"

	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// checkSketches builds the same sketches straight from the input, without
// saving, crashing or the library, and compares. It also compares the sketches
// with exact answers.
func checkSketches(topic string) bool {
	type part struct {
		job.Sketches
		distinct map[string]bool
		counts   map[string]int64
		values   []float64
	}
	parts := map[string]*part{}
	read(*in, func(r *kgo.Record) {
		k := fmt.Sprint("partition-", r.Partition)
		p := parts[k]
		if p == nil {
			p = &part{distinct: map[string]bool{}, counts: map[string]int64{}}
			var err error
			p.D, err = job.Distinct.New()
			must(err)
			p.C, err = job.CountMin.New()
			must(err)
			p.T, err = job.Top.New()
			must(err)
			p.Q, err = job.Quantiles.New()
			must(err)
			parts[k] = p
		}
		must(p.Add(r.Key, r.Value))
		p.distinct[string(r.Key)+string(r.Value)] = true
		p.counts[string(r.Key)]++
		v, _ := strconv.ParseFloat(string(r.Value), 64)
		p.values = append(p.values, v)
	})
	got := map[string]string{}
	read(topic, func(r *kgo.Record) { got[string(r.Key)] = string(r.Value) })

	ok := len(got) == len(parts)
	var worstD, worstC, worstQ float64
	for k, p := range parts {
		exact, err := p.Exact()
		must(err)
		rest, same := strings.CutPrefix(got[k], exact+" ")
		if !same {
			log.Printf("  %s: want %s\n  got %s", k, exact, got[k])
			ok = false
			continue
		}
		est, _ := p.D.Estimate()
		worstD = max(worstD, abs(est/float64(len(p.distinct))-1))
		for item, n := range p.counts {
			e := p.C.Estimate([]byte(item))
			ok = ok && e >= n
			worstC = max(worstC, float64(e-n)/float64(len(p.values)))
		}
		sort.Float64s(p.values)
		var p50, p99 float64
		fmt.Sscanf(rest, "p50=%g p99=%g", &p50, &p99)
		for _, q := range [][2]float64{{0.5, p50}, {0.99, p99}} {
			// a value covers a range of ranks, because it occurs many times
			low := float64(sort.SearchFloat64s(p.values, q[1])) / float64(len(p.values))
			high := float64(sort.SearchFloat64s(p.values, q[1]+1)) / float64(len(p.values))
			worstQ = max(worstQ, low-q[0], q[0]-high)
		}
	}
	// Promised: about 1.6% typical for distinct, 2.72/2048 for count-min with
	// rare exceptions, 1.33% of rank for quantiles. Allow some bad luck.
	ok = ok && worstD < 0.05 && worstC < 0.003 && worstQ < 0.03
	verdict := "PASS"
	if !ok {
		verdict = "FAIL"
	}
	log.Printf("%s %s: %d partitions match a crash-free build of the same sketches: %v; worst errors: distinct %.1f%%, count-min %.3f%% of all records, quantile rank %.1f%%",
		verdict, topic, len(parts), ok, worstD*100, worstC*100, worstQ*100)
	return ok
}

func abs(x float64) float64 { return max(x, -x) }
