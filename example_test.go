package gokstreams_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Views per page, from a topic whose records are keyed by user.
func ExampleContext_Regroup() {
	countPage := func(c *gokstreams.Context, r *kgo.Record) error {
		n := uint64(1)
		if old := c.Get("views", r.Key); old != nil {
			n += binary.BigEndian.Uint64(old)
		}
		c.Put("views", r.Key, binary.BigEndian.AppendUint64(nil, n))
		c.Emit("views-per-page", r.Key, fmt.Append(nil, n))
		return nil
	}
	gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "views", Inputs: []string{"clicks-by-user"}, Stores: []string{"views"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			c.Regroup("by-page", r.Value, nil) // the value is the page
			return nil
		},
		Regroup: map[string]gokstreams.Processor{"by-page": countPage},
	})
}

// Every worker knows all shops, whichever orders it handles.
func ExampleContext_Global() {
	gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "orders", Inputs: []string{"orders"}, Global: []string{"shops"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			shop := c.Global("shops", r.Value)
			c.Emit("orders-with-shop", r.Key, shop)
			return nil
		},
	})
}

// Payments with their orders, and the orders nobody paid within ten minutes.
func ExampleJoinStreams() {
	join := &gokstreams.JoinStreams{
		Left: "orders", Right: "payments", Store: "waiting",
		Within: 10 * time.Minute, Grace: time.Minute,
		Join: func(c *gokstreams.Context, order, payment *kgo.Record) error {
			c.Emit("paid", order.Key, order.Value)
			return nil
		},
		Unmatched: func(c *gokstreams.Context, r *kgo.Record) error {
			if r.Topic == "orders" {
				c.Emit("unpaid", r.Key, r.Value)
			}
			return nil
		},
	}
	gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "payments", Inputs: []string{"orders", "payments"},
		Stores: []string{"waiting"}, Process: join.Process,
	})
}

// How many pages each visit had, where a visit ends after 30 quiet minutes.
func ExampleSessions() {
	type visit struct{ Pages int }
	visits := &gokstreams.Sessions[*visit]{
		Object: &gokstreams.Object[*visit]{
			Store:  "visits",
			New:    func() (*visit, error) { return &visit{}, nil },
			Encode: func(v *visit) ([]byte, error) { return json.Marshal(v) },
			Decode: func(b []byte) (*visit, error) { v := &visit{}; return v, json.Unmarshal(b, v) },
		},
		Gap: 30 * time.Minute, Grace: time.Minute,
		Merge: func(into, from *visit) error { into.Pages += from.Pages; return nil },
		Closed: func(c *gokstreams.Context, user []byte, w gokstreams.Window, v *visit) error {
			c.Emit("visits", user, fmt.Appendf(nil, "%d pages in %v", v.Pages, w.End.Sub(w.Start)))
			return nil
		},
	}
	gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "visits", Inputs: []string{"clicks"}, Stores: []string{"visits"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			return visits.Each(c, r, r.Key, func(_ gokstreams.Window, v *visit) error { v.Pages++; return nil })
		},
	})
}

// Payments of one card that add up to too much within ten minutes.
func ExampleSliding() {
	recent := &gokstreams.Sliding{Store: "payments", Size: 10 * time.Minute, Grace: time.Minute}
	gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "limits", Inputs: []string{"payments"}, Stores: []string{"payments"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			return recent.Each(c, r, r.Key, func(w gokstreams.Window, rs []*kgo.Record) error {
				if len(rs) > 5 {
					c.Emit("suspicious", r.Key, fmt.Appendf(nil, "%d payments since %v", len(rs), w.Start))
				}
				return nil
			})
		},
	})
}

// Sensors that have sent nothing for a minute, by the clock on the wall.
func ExampleTimers() {
	silence := &gokstreams.Timers{Store: "silence", Fire: func(c *gokstreams.Context, sensor []byte, at time.Time) error {
		c.Emit("silent-sensors", sensor, nil)
		return nil
	}}
	gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "silence", Inputs: []string{"readings"}, Stores: []string{"silence"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			silence.Set(c, r.Key, time.Now().Add(time.Minute))
			return nil
		},
		Tick: silence.Advance,
	})
}
