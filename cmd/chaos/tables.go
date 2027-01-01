package main

import (
	"log"

	"github.com/stengali/gokstreams/cmd/internal/job"
	"github.com/twmb/franz-go/pkg/kgo"
)

// checkTables joins the last rows of both topics by hand and compares that with
// the last result of each key.
func checkTables(topic string, foreign bool) bool {
	last := func(topic string) map[string]string {
		rows := map[string]string{}
		for _, rs := range byPartition(topic) {
			for _, r := range rs {
				if rows[string(r.Key)] = string(r.Value); job.Deleted(r.Value) {
					delete(rows, string(r.Key))
				}
			}
		}
		return rows
	}
	left, right := last(*in), last(*in+"-right")
	want := map[string]string{}
	for k, l := range left {
		name := k
		if foreign {
			name = "key-" + l
		}
		if r, ok := right[name]; ok || !foreign {
			want[k] = l + "," + r
		}
	}
	for k, r := range right {
		if _, ok := left[k]; !ok && !foreign {
			want[k] = "," + r
		}
	}
	got, results := map[string]string{}, 0
	read(topic, func(r *kgo.Record) {
		results++
		if got[string(r.Key)] = string(r.Value); r.Value == nil {
			delete(got, string(r.Key))
		}
	})
	wrong, missing, extra := 0, 0, 0
	for k, w := range want {
		if g, ok := got[k]; !ok {
			missing++
		} else if g != w {
			wrong++
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			extra++
		}
	}
	word := "PASS"
	if wrong+missing+extra > 0 {
		word = "FAIL"
	}
	log.Printf("%s %s: %d rows after %d results; wrong %d, missing %d, should be gone %d", word, topic, len(want), results, wrong, missing, extra)
	return word == "PASS"
}
