package iceberg_test

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/apache/iceberg-go/catalog"
	_ "github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/stengali/gokstreams/iceberg"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Keep a table with the newest total of every customer. The table's schema has
// the columns customer (its identifier field), total and changed.
func Example() {
	ctx := context.Background()
	cat, err := catalog.Load(ctx, "prod", nil) // from .iceberg-go.yaml
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(iceberg.Sink{
		Brokers: []string{"localhost:9092"},
		Topic:   "customer-totals",
		Name:    "totals-to-iceberg",
		Upsert:  true,
		Load: func(ctx context.Context) (*table.Table, error) {
			return cat.LoadTable(ctx, catalog.ToIdentifier("sales", "totals"))
		},
		Row: func(r *kgo.Record) ([]any, error) {
			if r.Value == nil { // the customer is gone
				return []any{string(r.Key), nil, nil}, nil
			}
			var v struct{ Total int64 }
			err := json.Unmarshal(r.Value, &v)
			return []any{string(r.Key), v.Total, r.Timestamp}, err
		},
		Every: time.Minute,
	}.Run(ctx))
}
