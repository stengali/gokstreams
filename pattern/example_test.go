package pattern_test

import (
	"fmt"
	"log"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/pattern"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Report three failed logins and then a transfer within five minutes, if there
// was no good login in between.
func Example() {
	type event struct {
		Kind   string
		Amount int
	}
	is := func(kind string) func(event, *pattern.Match[event]) bool {
		return func(e event, _ *pattern.Match[event]) bool { return e.Kind == kind }
	}
	suspicious := &pattern.Detector[event]{
		Store:  "suspicious",
		Decode: gokstreams.JSON[event]().Decode,
		Grace:  10 * time.Second, // events may arrive this much out of order
		Pattern: pattern.Pattern[event]{
			Steps: []pattern.Step[event]{
				{Name: "failed", Where: is("failed"), Min: 3},
				{Name: "transfer", Where: is("transfer"), Without: is("login")},
			},
			Within:  5 * time.Minute,
			Overlap: pattern.None,
		},
		Found: func(c *gokstreams.Context, key []byte, m *pattern.Match[event]) error {
			took := m.Last().Time.Sub(m.First().Time)
			c.Emit("alerts", key, fmt.Appendf(nil, "%d moved %v after the first failed login", m.Of("transfer")[0].Amount, took))
			return nil
		},
	}

	// The same Config runs with Kafka; the tester needs none.
	t, err := gokstreams.NewTester(gokstreams.Config{
		App: "fraud", Inputs: []string{"events"}, Stores: []string{"suspicious"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error { return suspicious.Add(c, r, r.Key) },
	}, 1)
	if err != nil {
		log.Fatal(err)
	}
	defer t.Close()
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for i, v := range []string{`{"Kind":"failed"}`, `{"Kind":"failed"}`, `{"Kind":"failed"}`, `{"Kind":"transfer","Amount":900}`, `{"Kind":"logout"}`} {
		r := &kgo.Record{Topic: "events", Key: []byte("ann"), Value: []byte(v), Timestamp: start.Add(time.Duration(i) * 20 * time.Second)}
		if err := t.Send(r); err != nil {
			log.Fatal(err)
		}
	}
	for _, r := range t.Read("alerts") {
		fmt.Printf("%s: %s\n", r.Key, r.Value)
	}
	// Output: ann: 900 moved 1m0s after the first failed login
}
