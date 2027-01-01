package gokstreams_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"strconv"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Report each customer once a day at most: what was reported is forgotten after
// a day without a word from them.
func ExampleExpiring() {
	reported := &gokstreams.Expiring{Store: "reported", After: 24 * time.Hour}
	log.Fatal(gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "once-a-day", Inputs: []string{"visits"}, Stores: []string{"reported"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			if err := reported.Advance(c, r.Timestamp); err != nil {
				return err
			}
			if reported.Get(c, r.Key) == nil {
				c.Emit("first-visits", r.Key, r.Value)
			}
			reported.Put(c, r.Key, []byte{1})
			return nil
		},
	}))
}

// Keep each order together with its customer, also when the customer changes.
func ExampleJoinForeign() {
	join := &gokstreams.JoinForeign{
		Name: "customer", Left: "orders", Right: "customers", Store: "orders-with-customers",
		Key: func(_, order []byte) ([]byte, error) {
			var o struct{ Customer int }
			err := json.Unmarshal(order, &o)
			return []byte(strconv.Itoa(o.Customer)), err
		},
		Changed: func(c *gokstreams.Context, orderID, order, customer []byte) error {
			if order == nil {
				c.Emit("full-orders", orderID, nil) // gone
				return nil
			}
			b, err := json.Marshal(map[string]json.RawMessage{"order": order, "customer": customer})
			c.Emit("full-orders", orderID, b)
			return err
		},
	}
	log.Fatal(gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "full-orders", Inputs: []string{"orders", "customers"},
		Stores: []string{"orders-with-customers"}, Process: join.Process, Regroup: join.Steps(),
	}))
}

// Ask a database about each record, many at a time.
func ExampleAsync() {
	var db *sql.DB // opened elsewhere
	log.Fatal(gokstreams.Run(context.Background(), gokstreams.Config{
		Brokers: []string{"localhost:9092"}, App: "add-country", Inputs: []string{"visits"},
		// This version follows one with another App, and goes on where it stopped.
		TakeOver: "add-country-1",
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			gokstreams.Async(c, r, func(ctx context.Context) (country string, err error) {
				ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				err = db.QueryRowContext(ctx, "SELECT country FROM users WHERE id = $1", string(r.Key)).Scan(&country)
				return country, err
			}, func(c *gokstreams.Context, country string, err error) error {
				if err != nil {
					return err
				}
				c.Emit("visits-by-country", []byte(country), r.Value)
				return nil
			})
			return nil
		},
	}))
}
