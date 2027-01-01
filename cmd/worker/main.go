// worker keeps, per key, a count, a sum and an order-sensitive hash.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Add is shared, in words, with the Java program: count, sum, hash=hash*31+v (64-bit wrap).
func Add(old []byte, v int64) []byte {
	var n, sum, h int64
	if old != nil {
		f := strings.Split(string(old), ",")
		n, _ = strconv.ParseInt(f[0], 10, 64)
		sum, _ = strconv.ParseInt(f[1], 10, 64)
		h, _ = strconv.ParseInt(f[2], 10, 64)
	}
	return fmt.Appendf(nil, "%d,%d,%d", n+1, sum+v, h*31+v)
}

func main() {
	broker := flag.String("broker", "localhost:9092", "")
	app := flag.String("app", "go-totals", "")
	in := flag.String("in", "orders", "")
	out := flag.String("out", "totals-go", "")
	txn := flag.Duration("txn-timeout", 5*time.Second, "")
	unsafe := flag.Bool("unsafe", false, "at-least-once, as a control")
	crash := flag.Float64("crash", 0, "chance of dying at each step of a commit")
	flag.Parse()
	log.SetPrefix(fmt.Sprintf("[%d] ", os.Getpid()))
	log.SetFlags(log.Lmicroseconds)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	g := gokstreams.ExactlyOnce
	if *unsafe {
		g = gokstreams.AtLeastOnce
	}
	err := gokstreams.Run(ctx, gokstreams.Config{
		Logf:    log.Printf,
		Brokers: []string{*broker}, App: *app, Inputs: []string{*in}, Stores: []string{"totals"}, TxnTimeout: *txn, Guarantee: g,
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			v, err := strconv.ParseInt(string(r.Value), 10, 64)
			if err != nil {
				return err
			}
			total := Add(c.Get("totals", r.Key), v)
			c.Put("totals", r.Key, total)
			c.Emit(*out, r.Key, total)
			return nil
		},
		Hook: func(p string) {
			if *crash > 0 && rand.Float64() < *crash {
				log.Printf("CRASH %s", p)
				syscall.Kill(os.Getpid(), syscall.SIGKILL)
				select {}
			}
		},
	})
	if err != nil {
		log.Fatal(err)
	}
}
