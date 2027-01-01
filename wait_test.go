package gokstreams

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// An input without records holds up the others for WaitForInputs, and only then.
func TestWaitForInputs(t *testing.T) {
	got := ""
	k, err := NewTester(Config{App: "a", Inputs: []string{"x", "y"}, WaitForInputs: 300 * time.Millisecond,
		Process: func(_ *Context, r *kgo.Record) error { got += string(r.Value); return nil }}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	m, task := k.m, k.m.tasks[0]
	m.inTxn = true
	task.queues, task.paused, task.ends = map[string][]*kgo.Record{}, map[string]bool{}, map[string]int64{}
	m.cfg.CommitEvery = time.Second
	add := func(topic, value string, at int64) {
		task.queues[topic] = append(task.queues[topic], &kgo.Record{Topic: topic, Value: []byte(value), Timestamp: time.Unix(at, 0)})
	}
	merge := func(want string) {
		t.Helper()
		if err := m.merge(task); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	add("x", "b", 2)
	merge("")
	add("y", "a", 1) // older, and in time
	merge("a")
	time.Sleep(350 * time.Millisecond)
	merge("ab")
	add("x", "c", 3)
	merge("abc") // still quiet: no new wait for each record
	add("x", "e", 5)
	add("y", "d", 4)
	add("x", "f", 6)
	merge("abcd") // there was something in between, so it waits again
}
