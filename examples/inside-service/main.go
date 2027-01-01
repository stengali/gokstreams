// An ordinary HTTP service that also keeps running totals in the background.
// For the other style, a separate worker process, see cmd/worker: the
// processing code is the same, only what surrounds it differs.
package main

import (
	"context"
	"errors"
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

	app := gokstreams.New(gokstreams.Config{
		Brokers:  []string{*broker},
		App:      "order-counter",
		Inputs:   []string{*in},
		Stores:   []string{"counts"},
		Process:  count,
		Workers:  1, // leave the other cores to the service
		Endpoint: *addr,
		Logf:     log.Printf,
	})
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx) }()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	// The current count of a key, straight from the state. With several copies
	// of this service running, each has some of the keys and knows who has the rest.
	mux.HandleFunc("/counts/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := []byte(r.PathValue("key"))
		var n []byte
		err := app.View(key, func(v *gokstreams.View) (err error) {
			n, err = v.Get("counts", key)
			return err
		})
		var moved *gokstreams.NotHere
		switch {
		case errors.As(err, &moved) && moved.Endpoint != "":
			http.Redirect(w, r, "http://"+moved.Endpoint+r.URL.Path, http.StatusTemporaryRedirect)
		case err != nil:
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		default:
			w.Write(append(n, '\n'))
		}
	})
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
