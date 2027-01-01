// worker keeps, per key, a count, a sum and an order-sensitive hash.
package main

import (
	"context"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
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

func totals(out string) gokstreams.Processor {
	return func(c *gokstreams.Context, r *kgo.Record) error {
		v, err := strconv.ParseInt(string(r.Value), 10, 64)
		if err != nil {
			return err
		}
		total := Add(c.Get("totals", r.Key), v)
		c.Put("totals", r.Key, total)
		c.Emit(out, r.Key, total)
		return nil
	}
}

func main() {
	broker := flag.String("broker", "localhost:9092", "")
	name := flag.String("app", "go-totals", "")
	in := flag.String("in", "orders", "")
	out := flag.String("out", "totals-go", "")
	txn := flag.Duration("txn-timeout", 5*time.Second, "")
	unsafe := flag.Bool("unsafe", false, "at-least-once, as a control")
	crash := flag.Float64("crash", 0, "chance of dying at each step of a commit")
	members := flag.Int("members", 1, "members in this process")
	service := flag.Bool("service", false, "also be a busy HTTP service, and log how fast it answers")
	job := flag.String("job", "totals", "totals, sketches, windows, join, outer, table, regroup, global, sessions, sliding, timers, patterns, async, expiring, tables, foreign or letters")
	listen := flag.String("listen", "", "answer questions about totals on this host:port")
	takeOver := flag.String("take-over", "", "app to take the state from")
	wait := flag.Duration("wait", 0, "how long an input without records holds up the others")
	standbys := flag.Int("standbys", 0, "how many warm copies of each partition")
	pace := flag.Duration("pace", 0, "sleep this long after every 100 records (one member only)")
	flag.Parse()
	log.SetPrefix(fmt.Sprintf("[%d] ", os.Getpid()))
	log.SetFlags(log.Lmicroseconds)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go memory(ctx)
	g := gokstreams.ExactlyOnce
	if *unsafe {
		g = gokstreams.AtLeastOnce
	}
	process, stores := totals(*out), []string{"totals"}
	if *job == "sketches" {
		process, stores = sketches(*out), sketchStores
	}
	if *job == "windows" {
		process, stores = windows(*out), []string{"windows"}
	}
	inputs := []string{*in}
	switch *job {
	case "join", "outer":
		inputs = append(inputs, *in+"-right")
		process, stores = joinStreams(*in, inputs[1], *out, *job == "outer"), []string{"waiting"}
	case "table":
		inputs = append(inputs, *in+"-right")
		process, stores = joinTable(*in, inputs[1], *out), []string{"table"}
	}
	var regrouped map[string]gokstreams.Processor
	var global []string
	dead := ""
	var tick func(*gokstreams.Context, time.Time) error
	switch *job {
	case "regroup":
		process, regrouped = regroup(*out)
	case "letters":
		process, dead = letters(*out), *out+"-dead"
	case "sessions":
		process, stores = sessions(*out), []string{"windows"}
	case "sliding":
		process, stores = sliding(*out), []string{"windows"}
	case "timers":
		process, tick = timers(*out)
		stores = []string{"quiet", "wall"}
	case "tables", "foreign":
		inputs = append(inputs, *in+"-right")
		process, regrouped = joinTables(*in, inputs[1], *out, *job == "foreign")
		stores = []string{"tables"}
	case "async":
		process = slowly(process)
	case "expiring":
		process, stores = expiring(*out), []string{"bursts"}
	case "patterns":
		process, stores = patterns(*out), []string{"theft", "unpaid"}
	case "global":
		global = []string{*in + "-table"}
		process, stores = lookUp(global[0], *out), nil
	}
	work := process
	process = func(c *gokstreams.Context, r *kgo.Record) error {
		processed.Add(1)
		return work(c, r)
	}
	if *pace > 0 {
		fast, n := process, 0
		process = func(c *gokstreams.Context, r *kgo.Record) error {
			if n++; n%100 == 0 {
				time.Sleep(*pace)
			}
			return fast(c, r)
		}
	}
	if *service {
		stopped := make(chan struct{})
		defer func() { <-stopped; log.Print("service and totals both stopped cleanly") }()
		go func() { defer close(stopped); serve(ctx) }()
	}
	app := gokstreams.New(gokstreams.Config{
		Endpoint: *listen,
		Standbys: *standbys, WaitForInputs: *wait,
		TakeOver: *takeOver,
		Logf:     log.Printf,
		Workers:  *members,
		// The chaos test gives each worker its own directory, which a
		// replacement for a killed worker inherits.
		StateDir: os.Getenv("STATE_DIR"),
		Brokers:  strings.Split(*broker, ","), App: *name, Inputs: inputs, Stores: stores, TxnTimeout: *txn, Guarantee: g,
		Process: process, Regroup: regrouped, Global: global, DeadLetter: dead, Tick: tick, TickEvery: 200 * time.Millisecond,
		Hook: func(p string) {
			if *crash > 0 && rand.Float64() < *crash {
				log.Printf("CRASH %s", p)
				syscall.Kill(os.Getpid(), syscall.SIGKILL)
				select {}
			}
		},
	})
	if *listen != "" {
		go func() { log.Print(http.ListenAndServe(*listen, answer(app))) }()
	}
	if err := app.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

// serve stands in for a team's own HTTP service sharing the process.
func serve(ctx context.Context) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := sha256.Sum256(make([]byte, 64<<10)) // some real work per request
		fmt.Fprintf(w, "%x", h)
	}))
	defer srv.Close()
	var took []time.Duration
	report := time.NewTicker(5 * time.Second)
	defer report.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-report.C:
			slices.Sort(took)
			if n := len(took); n > 0 {
				log.Printf("HTTP: %d requests, median %v, slowest 1%% over %v", n, took[n/2], took[n*99/100])
			}
			took = took[:0]
		case <-time.After(5 * time.Millisecond):
			start := time.Now()
			resp, err := http.Get(srv.URL)
			if err != nil {
				log.Printf("HTTP FAILED: %v", err)
				continue
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			took = append(took, time.Since(start))
		}
	}
}

// processed counts calls, including those of transactions that fail later.
var processed atomic.Int64

// memory logs, where /proc exists, what the process uses now and has used at most.
func memory(ctx context.Context) {
	for {
		b, err := os.ReadFile("/proc/self/status")
		if err != nil {
			return
		}
		var now, peak string
		for line := range strings.Lines(string(b)) {
			if v, ok := strings.CutPrefix(line, "VmRSS:"); ok {
				now = strings.TrimSpace(v)
			} else if v, ok := strings.CutPrefix(line, "VmHWM:"); ok {
				peak = strings.TrimSpace(v)
			}
		}
		log.Printf("LOAD memory now %s, peak %s; processed %d", now, peak, processed.Load())
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}
