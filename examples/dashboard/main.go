// A demo: invented coffee orders go into Kafka, gokstreams keeps live totals, and
// StarRocks serves them to a dashboard. A button on the page kills workers.
//
//	docker compose up -d --wait
//	go run .
//
// and then http://localhost:8080. The counting is in worker.go. Next to it, the
// same code runs with transactions turned off, to show what they are for.
package main

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	brokers = flag.String("brokers", "localhost:9092", "Kafka, as seen from here")
	inside  = flag.String("inside", "kafka:29092", "Kafka, as seen from StarRocks")
	sr      = flag.String("starrocks", "localhost:9030", "")
	addr    = flag.String("addr", "localhost:8080", "where to serve the page")
	rate    = flag.Int("rate", 200, "orders per second")
	worker  = flag.String("worker", "", "internal: exact or loose")
	run     = flag.String("run", "", "internal")

	//go:embed page.html
	page []byte

	items = []string{"latte", "espresso", "cappuccino", "tea", "croissant", "muffin"}
	price = []int64{450, 300, 425, 280, 350, 325}
)

func main() {
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	if *worker != "" {
		err = work(ctx, *worker, *run)
	} else {
		err = demo(ctx)
	}
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

// state is what the page shows.
type state struct {
	Sent    int64   `json:"sent"`
	Paused  bool    `json:"paused"`
	Exact   sums    `json:"exact"`
	Loose   sums    `json:"loose"`
	Workers []*proc `json:"workers"`
	Table   []total `json:"table"` // from StarRocks
	latest  map[string]total
	mu      sync.Mutex
}

type sums struct {
	Orders int64 `json:"orders"`
	Extra  int64 `json:"extra"`
}

func demo(ctx context.Context) error {
	*run = fmt.Sprint(time.Now().Unix()) // topics of its own each time
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.DefaultProduceTopic("orders-"+*run),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ConsumeTopics("totals-"+*run),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		return err
	}
	defer cl.Close()
	for _, t := range []string{"orders-", "totals-"} {
		if _, err := kadm.NewClient(cl).CreateTopic(ctx, int32(len(items)), 1, nil, t+*run); err != nil {
			return fmt.Errorf("is Kafka running? %w", err)
		}
	}
	db, err := sql.Open("mysql", "root@tcp("+*sr+")/?interpolateParams=true")
	if err != nil {
		return err
	}
	defer db.Close()
	if err := table(ctx, db); err != nil {
		return fmt.Errorf("is StarRocks running? %w", err)
	}

	s := &state{latest: map[string]total{}}
	var wg sync.WaitGroup
	for _, mode := range []string{"exact", "loose"} {
		for i := range 3 {
			p := &proc{Mode: mode, Name: fmt.Sprint(i + 1)}
			s.Workers = append(s.Workers, p)
			wg.Go(func() { p.keepUp(ctx, &s.mu) })
		}
	}
	defer wg.Wait()
	wg.Go(func() { s.sell(ctx, cl) })
	wg.Go(func() { s.follow(ctx, cl) })
	wg.Go(func() { s.query(ctx, db) })
	return s.serve(ctx)
}

// table makes the table in StarRocks, and a job there that keeps reading the
// totals from Kafka. A newer total of an item replaces the older one.
func table(ctx context.Context, db *sql.DB) error {
	for _, q := range []string{
		`CREATE DATABASE IF NOT EXISTS shop`,
		`CREATE TABLE shop.totals_` + *run + ` (mode VARCHAR(10), item VARCHAR(50), orders BIGINT, cents BIGINT, extra BIGINT)
			PRIMARY KEY (mode, item) DISTRIBUTED BY HASH (item) BUCKETS 1 PROPERTIES ("replication_num" = "1")`,
		`CREATE ROUTINE LOAD shop.totals_` + *run + ` ON totals_` + *run + ` COLUMNS (mode, item, orders, cents, extra)
			PROPERTIES ("format" = "json", "jsonpaths" = "[\"$.mode\",\"$.item\",\"$.orders\",\"$.cents\",\"$.extra\"]",
				"desired_concurrent_number" = "1", "max_batch_interval" = "5")
			FROM KAFKA ("kafka_broker_list" = "` + *inside + `", "kafka_topic" = "totals-` + *run + `",
				"property.kafka_default_offsets" = "OFFSET_BEGINNING", "property.isolation.level" = "read_committed")`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// sell writes orders. Each item has its own partition, so that every worker has
// something to do.
func (s *state) sell(ctx context.Context, cl *kgo.Client) {
	var n [6]int64
	every := time.NewTicker(50 * time.Millisecond)
	defer every.Stop()
	for ctx.Err() == nil {
		<-every.C
		s.mu.Lock()
		paused := s.Paused
		s.mu.Unlock()
		if paused {
			continue
		}
		for range *rate / 20 {
			i := min(rand.IntN(len(items)), rand.IntN(len(items)+2)) // some sell better
			n[i]++
			v, _ := json.Marshal(order{N: n[i], Cents: price[i]})
			cl.Produce(ctx, &kgo.Record{Key: []byte(items[i]), Value: v, Partition: int32(i)}, func(_ *kgo.Record, err error) {
				if err != nil && ctx.Err() == nil {
					log.Fatal("writing orders: ", err)
				}
				s.mu.Lock()
				s.Sent++
				s.mu.Unlock()
			})
		}
	}
}

// follow reads the totals straight from Kafka.
func (s *state) follow(ctx context.Context, cl *kgo.Client) {
	for ctx.Err() == nil {
		fs := cl.PollFetches(ctx)
		s.mu.Lock()
		fs.EachRecord(func(r *kgo.Record) {
			var t total
			if json.Unmarshal(r.Value, &t) == nil {
				s.latest[string(r.Key)] = t
			}
		})
		s.Exact, s.Loose = sums{}, sums{}
		for _, t := range s.latest {
			sum := &s.Exact
			if t.Mode == "loose" {
				sum = &s.Loose
			}
			sum.Orders += t.Orders
			sum.Extra += t.Extra
		}
		s.mu.Unlock()
	}
}

// query asks StarRocks every second.
func (s *state) query(ctx context.Context, db *sql.DB) {
	for ; ctx.Err() == nil; time.Sleep(time.Second) {
		rows, err := db.QueryContext(ctx, `SELECT item, orders, cents FROM shop.totals_`+*run+` WHERE mode = 'exact' ORDER BY cents DESC`)
		if err != nil {
			if ctx.Err() == nil {
				log.Print("StarRocks: ", err)
			}
			continue
		}
		table := []total{}
		for rows.Next() {
			var t total
			if err = rows.Scan(&t.Item, &t.Orders, &t.Cents); err != nil {
				break
			}
			table = append(table, t)
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			log.Print("StarRocks: ", err)
			continue
		}
		s.mu.Lock()
		s.Table = table
		s.mu.Unlock()
	}
}

func (s *state) serve(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { w.Write(page) })
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		json.NewEncoder(w).Encode(s)
	})
	mux.HandleFunc("POST /pause", func(http.ResponseWriter, *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.Paused = !s.Paused
	})
	// Kills one worker of each kind.
	mux.HandleFunc("POST /kill", func(http.ResponseWriter, *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		n := rand.IntN(3)
		for _, p := range []*proc{s.Workers[n], s.Workers[3+n]} {
			if p.Alive {
				p.cmd.Process.Signal(syscall.SIGUSR1)
			}
		}
	})
	srv := &http.Server{Addr: *addr, Handler: mux}
	context.AfterFunc(ctx, func() { srv.Close() })
	log.Print("open http://", *addr)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}
	return nil
}

// A proc is a worker process.
type proc struct {
	Mode  string `json:"mode"`
	Name  string `json:"name"`
	Alive bool   `json:"alive"`
	cmd   *exec.Cmd
}

// keepUp starts the process, and again 10 seconds after it died.
func (p *proc) keepUp(ctx context.Context, mu *sync.Mutex) {
	for ctx.Err() == nil {
		cmd := exec.Command(os.Args[0], "-worker", p.Mode, "-run", *run, "-brokers", *brokers)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			log.Fatal(err)
		}
		stop := context.AfterFunc(ctx, func() { cmd.Process.Signal(os.Interrupt) })
		mu.Lock()
		p.cmd, p.Alive = cmd, true
		mu.Unlock()
		err := cmd.Wait()
		stop()
		mu.Lock()
		p.Alive = false
		mu.Unlock()
		if ctx.Err() == nil {
			log.Printf("worker %s %s is gone: %v", p.Mode, p.Name, err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Second):
		}
	}
}
