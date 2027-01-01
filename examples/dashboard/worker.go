package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// An order has the item as its key. N numbers the orders of each item, which
// lets everyone see at any moment whether a count is right.
type order struct {
	N     int64 `json:"n"`
	Cents int64 `json:"cents"`
}

type total struct {
	Mode   string `json:"mode"`
	Item   string `json:"item"`
	Orders int64  `json:"orders"`
	Cents  int64  `json:"cents"`
	Extra  int64  `json:"extra"` // how many orders more than there were
}

var (
	totals    = gokstreams.JSON[total]()
	guarantee = map[string]gokstreams.Guarantee{"exact": gokstreams.ExactlyOnce, "loose": gokstreams.AtLeastOnce}
)

// work is a worker process. This is all there is to using the library: a function
// for one record, and which topics it is for.
func work(ctx context.Context, mode, run string) error {
	state := &gokstreams.Table[total]{Store: "totals", Codec: totals}
	var die atomic.Bool
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGUSR1)
		<-c
		die.Store(true)
	}()
	return gokstreams.Run(ctx, gokstreams.Config{
		Brokers:     strings.Split(*brokers, ","),
		App:         "demo-" + mode + "-" + run,
		Inputs:      []string{"orders-" + run},
		Stores:      []string{"totals"},
		Guarantee:   guarantee[mode],
		CommitEvery: 500 * time.Millisecond,
		TxnTimeout:  4 * time.Second,
		Logf:        log.Printf,
		Process: gokstreams.Typed(gokstreams.JSON[order](), func(c *gokstreams.Context, r *kgo.Record, o order) error {
			t, _, err := state.Get(c, r.Key)
			if err != nil {
				return err
			}
			t.Mode, t.Item = mode, string(r.Key)
			t.Orders++
			t.Cents += o.Cents
			t.Extra = t.Orders - o.N
			if err := state.Put(c, r.Key, t); err != nil {
				return err
			}
			c.EmitAtCommit("totals-"+run, []byte(mode+"/"+t.Item), func() ([]byte, error) { return json.Marshal(t) })
			return nil
		}),
		// The button on the page: die at the worst moment, when Kafka has the results
		// but has not yet heard how far we have read.
		Hook: func(point string) {
			if point == "after-flush" && die.Load() {
				syscall.Kill(os.Getpid(), syscall.SIGKILL)
			}
		},
	})
}
