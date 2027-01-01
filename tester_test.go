package gokstreams_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

func show(rs []*kgo.Record) string {
	s := ""
	for _, r := range rs {
		s += fmt.Sprintf("%s=%s ", r.Key, r.Value)
	}
	return s
}

// One program with a bit of everything, and the order in which things happen.
func TestTester(t *testing.T) {
	count := func(c *gokstreams.Context, r *kgo.Record) error {
		n := append(c.Get("counts", r.Key), '*')
		c.Put("counts", r.Key, n)
		c.Emit("out", r.Key, append(n, c.Global("names", r.Key)...))
		switch string(r.Value) {
		case "bad":
			return errors.New("no good")
		case "worse":
			panic("help")
		}
		return nil
	}
	timers := &gokstreams.Timers{Store: "timers", Fire: func(c *gokstreams.Context, key []byte, at time.Time) error {
		c.Emit("out", key, []byte("timer"))
		return nil
	}}
	cfg := gokstreams.Config{
		App: "test", Inputs: []string{"in"}, Stores: []string{"counts", "timers"}, Global: []string{"names"}, DeadLetter: "dead",
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			timers.Set(c, r.Key, r.Timestamp.Add(time.Minute))
			c.Regroup("by-value", r.Key[:1], r.Value)
			return nil
		},
		Regroup: map[string]gokstreams.Processor{"by-value": count},
		Tick:    timers.Advance,
	}
	tt, err := gokstreams.NewTester(cfg, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer tt.Close()
	noon := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	send := func(topic, key, value string) {
		t.Helper()
		if err := tt.Send(&kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(value), Timestamp: noon}); err != nil {
			t.Fatal(err)
		}
	}
	want := func(topic, want string) []*kgo.Record {
		t.Helper()
		rs := tt.Read(topic)
		if show(rs) != want {
			t.Fatalf("%s: got %q, want %q", topic, show(rs), want)
		}
		return rs
	}
	send("names", "a", "Anna")
	send("in", "a1", "x")
	send("in", "a2", "x")
	send("in", "b1", "x")
	rs := want("out", "a=*Anna a=**Anna b=* ")
	if !rs[0].Timestamp.Equal(noon) {
		t.Fatal("the time of the record was not passed on")
	}
	send("in", "a1", "bad")
	send("in", "a1", "worse")
	want("out", "") // nothing remains of what they did
	dead := want("dead", "a=bad a=worse ")
	if h := fmt.Sprint(string(dead[0].Headers[1].Value), string(dead[1].Headers[1].Value), string(dead[0].Headers[2].Value)); h != "no good"+"panic: help"+"test-by-value-regroup" {
		t.Fatal(h)
	}
	if err := tt.Restart(); err != nil {
		t.Fatal(err)
	}
	send("in", "a3", "x")
	want("out", "a=***Anna ")
	var seen []byte
	if err := tt.App().View([]byte("a"), func(v *gokstreams.View) (err error) {
		seen, err = v.Get("counts", []byte("a"))
		return
	}); err != nil || string(seen) != "***" {
		t.Fatal(string(seen), err)
	}
	if err := tt.Tick(noon.Add(59 * time.Second)); err != nil {
		t.Fatal(err)
	}
	want("out", "")
	if err := tt.Tick(noon.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if n := len(tt.Read("out")); n != 4 {
		t.Fatalf("%d timers, want 4", n)
	}

	cfg.DeadLetter = ""
	t2, err := gokstreams.NewTester(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer t2.Close()
	if err := t2.Send(&kgo.Record{Topic: "in", Key: []byte("a"), Value: []byte("bad")}); err == nil || t2.Read("out") != nil {
		t.Fatal("expected an error, and nothing else")
	}
}
