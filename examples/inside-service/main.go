// An ordinary HTTP service that also keeps running totals in the background.
// For the other style, a separate worker process, see cmd/worker: the
// processing code is the same, only what surrounds it differs.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

func count(c *gokstreams.Context, r *kgo.Record) error {
	n, _ := strconv.Atoi(string(c.Get("counts", r.Key)))
	total := strconv.AppendInt(nil, int64(n+1), 10)
	c.Put("counts", r.Key, total)
	c.Emit("order-counts", r.Key, total)
	return nil
}

func main() {
	broker := flag.String("broker", "localhost:9092", "")
	addr := flag.String("addr", "localhost:8080", "")
	in := flag.String("in", "orders", "")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	done := make(chan error, 1)
	go func() {
		done <- gokstreams.Run(ctx, gokstreams.Config{
			Brokers: []string{*broker},
			App:     "order-counter",
			Inputs:  []string{*in},
			Stores:  []string{"counts"},
			Process: count,
			Workers: 1, // leave the other cores to the service
			Logf:    log.Printf,
		})
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			log.Print(err)
			stop()
		}
	}()

	<-ctx.Done()
	bye, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(bye)
	if err := <-done; err != nil {
		log.Fatal(err)
	}
	log.Print("stopped cleanly")
}
