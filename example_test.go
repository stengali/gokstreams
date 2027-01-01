package gokstreams_test

import (
	"context"
	"encoding/binary"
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
