package gokstreams

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A second version of a program has one more store and one more input, and goes
// on counting where the first one stopped.
func TestTakeOver(t *testing.T) {
	brokers := os.Getenv("GOKSTREAMS_TEST_BROKERS")
	if brokers == "" {
		t.Skip("set GOKSTREAMS_TEST_BROKERS to run this")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	name := fmt.Sprintf("takeover-%d", time.Now().UnixNano())
	in, more, out := name+"-in", name+"-more", name+"-out"
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.ConsumeTopics(out), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if res, err := kadm.NewClient(cl).CreateTopics(ctx, 3, 1, nil, in, more, out); err != nil || res.Error() != nil {
		t.Fatal(err, res.Error())
	}
	version := func(app, from string, inputs, stores []string) (stop func()) {
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, Config{Brokers: strings.Split(brokers, ","), App: app, TakeOver: from, Inputs: inputs, Stores: stores, Logf: t.Logf,
				Process: func(c *Context, r *kgo.Record) error {
					for _, s := range stores {
						c.Put(s, r.Key, append(c.Get(s, r.Key), 'x'))
						c.Emit(out, append([]byte(s+" "), r.Key...), c.Get(s, r.Key))
					}
					return nil
				}})
		}()
		return func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}
	last := map[string]string{}
	feed := func(topic string, want int) {
		t.Helper()
		for i := range 30 {
			if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte{'a' + byte(i%10)}}).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
		for want > 0 {
			fs := cl.PollFetches(ctx)
			if ctx.Err() != nil {
				t.Fatalf("%d results missing, have %v", want, last)
			}
			fs.EachRecord(func(r *kgo.Record) { want--; last[string(r.Key)] = string(r.Value) })
		}
	}
	stop := version(name+"-1", "", []string{in}, []string{"old"})
	feed(in, 30)
	stop()
	stop = version(name+"-2", name+"-1", []string{in, more}, []string{"new", "old"})
	feed(in, 60)
	feed(more, 60)
	stop()
	if len(last) != 20 {
		t.Errorf("%d results", len(last))
	}
	for k, v := range last {
		want := "xxxxxx"
		if strings.HasPrefix(k, "old") {
			want = "xxxxxxxxx"
		}
		if v != want {
			t.Errorf("%s: %s, want %s", k, v, want)
		}
	}
}
