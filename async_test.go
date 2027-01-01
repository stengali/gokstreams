package gokstreams

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestAsync(t *testing.T) {
	k, err := NewTester(Config{App: "a", Inputs: []string{"in"}, Stores: []string{"s"}, DeadLetter: "dead",
		Process: func(c *Context, r *kgo.Record) error {
			c.Put("s", []byte("n"), append(c.Get("s", []byte("n")), 'p'))
			Async(c, r, func(context.Context) (string, error) {
				switch string(r.Value) {
				case "bad":
					return "", errors.New("no such thing")
				case "panic":
					panic("oh")
				}
				return string(r.Value) + "!", nil
			}, func(c *Context, v string, err error) error {
				if err != nil {
					return err
				}
				c.Put("s", []byte("n"), append(c.Get("s", []byte("n")), 't'))
				c.Emit("out", r.Key, fmt.Appendf(nil, "%s %s", v, c.Get("s", []byte("n"))))
				return nil
			})
			return nil
		}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	for _, v := range []string{"a", "bad", "panic", "b"} {
		if err := k.Send(&kgo.Record{Topic: "in", Key: []byte("k"), Value: []byte(v)}); err != nil {
			t.Fatal(err)
		}
	}
	out := k.Read("out")
	// Nothing is left of what Process did for the two that failed.
	if len(out) != 2 || string(out[0].Value) != "a! pt" || string(out[1].Value) != "b! ptpt" {
		t.Errorf("out: %s", out[len(out)-1].Value)
	}
	if n := len(k.Read("dead")); n != 2 {
		t.Errorf("%d dead letters", n)
	}
}

// Calls run side by side, and then in the order of the records.
func TestAsyncOrder(t *testing.T) {
	k, err := NewTester(Config{App: "a", Inputs: []string{"in"}, Process: func(*Context, *kgo.Record) error { return nil }}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	task := k.m.tasks[0]
	var got []int
	for i := range 20 {
		r := &kgo.Record{Topic: "in", Offset: int64(i)}
		Async(&Context{t: task, m: k.m}, r, func(context.Context) (int, error) {
			time.Sleep(time.Duration(20-i) * 2 * time.Millisecond)
			return i, nil
		}, func(_ *Context, v int, _ error) error { got = append(got, v); return nil })
	}
	begin := time.Now()
	if err := k.m.answers(t.Context(), task, 0); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took > 300*time.Millisecond { // one after the other it is 420
		t.Errorf("took %v", took)
	}
	for i, v := range got {
		if i != v {
			t.Fatal(got)
		}
	}
}

func TestExpiring(t *testing.T) {
	e := &Expiring{Store: "s", After: time.Minute, Expired: func(c *Context, key, value []byte) error {
		c.Emit("out", key, value)
		return nil
	}}
	k, err := NewTester(Config{App: "a", Inputs: []string{"in"}, Stores: []string{"s"},
		Process: func(c *Context, r *kgo.Record) error {
			if err := e.Advance(c, r.Timestamp); err != nil {
				return err
			}
			if string(r.Value) != "look" {
				e.Put(c, r.Key, r.Value)
				return nil
			}
			all := ""
			err := e.Range(c, nil, nil, func(k, v []byte) error { all += fmt.Sprintf("%s=%s ", k, v); return nil })
			c.Emit("seen", r.Key, []byte(all))
			return err
		}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	start := time.Unix(1e9, 0)
	for _, s := range []struct {
		at         int
		key, value string
	}{{0, "a", "1"}, {10, "b", "2"}, {50, "a", "3"}, {60, "c", "4"}, {69, "x", "look"}, {70, "x", "look"}, {65, "d", "5"}, {110, "x", "look"}, {130, "x", "look"}} {
		if err := k.Send(&kgo.Record{Topic: "in", Key: []byte(s.key), Value: []byte(s.value), Timestamp: start.Add(time.Duration(s.at) * time.Second)}); err != nil {
			t.Fatal(err)
		}
		if err := k.Restart(); err != nil {
			t.Fatal(err)
		}
	}
	var got string
	for _, r := range k.Read("seen") {
		got += string(r.Value) + "|"
	}
	for _, r := range k.Read("out") {
		got += fmt.Sprintf("%s=%s ", r.Key, r.Value)
	}
	if want := "a=3 b=2 c=4 |a=3 c=4 |c=4 d=5 ||b=2 a=3 c=4 d=5 "; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
