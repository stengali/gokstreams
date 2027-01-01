// Command crash fills a topic, copies it into Iceberg tables with workers that
// are killed and frozen all the time, and then compares the tables with the
// topic row by row.
//
//	go run ./cmd/crash -brokers localhost:9092
//	go run ./cmd/crash -brokers localhost:9092 -naive   # must fail
//
// It keeps the tables on the local disk with a SQLite catalog. For a REST catalog
// and object storage give its address and what else iceberg-go has to know:
//
//	-catalog http://localhost:8181 -props s3.endpoint=http://localhost:8333,s3.region=us-east-1
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	_ "github.com/apache/iceberg-go/catalog/rest"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	_ "github.com/apache/iceberg-go/io/gocloud"
	"github.com/apache/iceberg-go/table"
	"github.com/stengali/gokstreams/iceberg"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/uptrace/bun/driver/sqliteshim"
)

var (
	brokers = flag.String("brokers", "localhost:9092", "Kafka")
	dir     = flag.String("dir", "", "where the tables go (default: a new directory)")
	length  = flag.Duration("for", 40*time.Second, "how long to write and crash")
	rate    = flag.Int("rate", 3000, "records per second")
	naive   = flag.Bool("naive", false, "keep the position in Kafka instead of in the table")
	rest    = flag.String("catalog", "", "address of a REST catalog, instead of a local one")
	props   = flag.String("props", "", "its properties, name=value,name=value")
	worker  = flag.String("worker", "", "internal: log or latest")
	topic   = flag.String("topic", "", "internal")
)

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *worker != "" {
		err := work(ctx)
		if ctx.Err() == nil {
			log.Fatal(err)
		}
		return
	}
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func open(ctx context.Context) (catalog.Catalog, error) {
	if *rest != "" {
		p := ice.Properties{"type": "rest", "uri": *rest}
		for _, kv := range strings.Split(*props, ",") {
			if k, v, ok := strings.Cut(kv, "="); ok {
				p[k] = v
			}
		}
		return catalog.Load(ctx, "crash", p)
	}
	db, err := sql.Open(sqliteshim.ShimName, "file:"+*dir+"/catalog.db?_busy_timeout=10000&_journal_mode=WAL")
	if err != nil {
		return nil, err
	}
	return sqlcat.NewCatalog(ctx, "crash", db, sqlcat.SQLite, ice.Properties{
		"init_catalog_tables": "true", "warehouse": "file://" + *dir,
	})
}

func loader(c catalog.Catalog, name string) func(context.Context) (*table.Table, error) {
	return func(ctx context.Context) (*table.Table, error) {
		return c.LoadTable(ctx, catalog.ToIdentifier("crash", name))
	}
}

func work(ctx context.Context) error {
	c, err := open(ctx)
	if err != nil {
		return err
	}
	load := loader(c, *worker)
	s := iceberg.Sink{
		Brokers: strings.Split(*brokers, ","), Topic: *topic, Name: *topic + "-" + *worker,
		Load: func(ctx context.Context) (*table.Table, error) {
			go stumble()
			return load(ctx)
		},
		Every: 500 * time.Millisecond, Upsert: *worker == "latest",
		Client: []kgo.Opt{kgo.SessionTimeout(6 * time.Second), kgo.HeartbeatInterval(time.Second)},
		Logf:   log.Printf,
	}
	s.Row = func(r *kgo.Record) ([]any, error) { return []any{r.Partition, r.Offset, string(r.Value)}, nil }
	if s.Upsert {
		s.Row = func(r *kgo.Record) ([]any, error) { return []any{string(r.Key), string(r.Value)}, nil }
	}
	if *naive {
		return careless(ctx, s)
	}
	return s.Run(ctx)
}

// stumble is called as each commit begins. It sometimes kills or freezes this
// process a moment later: while it writes files, commits, or has just done so.
func stumble() {
	n := rand.IntN(100)
	time.Sleep(time.Duration(rand.IntN(100)) * time.Millisecond)
	switch {
	case n < 12:
		log.Print("killing myself")
		syscall.Kill(os.Getpid(), syscall.SIGKILL)
	case n < 18:
		log.Print("freezing myself")
		syscall.Kill(os.Getpid(), syscall.SIGSTOP)
	}
}

// careless adds the rows first and tells Kafka the position afterwards, as
// most hand-written copies do.
func careless(ctx context.Context, s iceberg.Sink) error {
	cl, err := kgo.NewClient(append(s.Client, kgo.SeedBrokers(s.Brokers...), kgo.ConsumerGroup(s.Name),
		kgo.ConsumeTopics(s.Topic), kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
	if err != nil {
		return err
	}
	defer cl.Close()
	for ctx.Err() == nil {
		var rs []*kgo.Record
		for end := time.Now().Add(s.Every); time.Now().Before(end); {
			wait, cancel := context.WithDeadline(ctx, end)
			rs = append(rs, cl.PollFetches(wait).Records()...)
			cancel()
		}
		if len(rs) == 0 {
			continue
		}
		t, err := s.Load(ctx)
		if err != nil {
			return err
		}
		schema, err := table.SchemaToArrowSchema(t.Schema(), nil, true, false)
		if err != nil {
			return err
		}
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		for _, r := range rs {
			b.Field(0).(*array.Int32Builder).Append(r.Partition)
			b.Field(1).(*array.Int64Builder).Append(r.Offset)
			b.Field(2).(*array.StringBuilder).Append(string(r.Value))
		}
		a := array.NewTableFromRecords(schema, []arrow.RecordBatch{b.NewRecordBatch()})
		if _, err := t.AppendTable(ctx, a, 10_000, nil); err != nil {
			return err
		}
		if err := cl.CommitRecords(ctx, rs...); err != nil {
			log.Print(err)
		}
	}
	return ctx.Err()
}

func run(ctx context.Context) error {
	var err error
	if *dir == "" {
		if *dir, err = os.MkdirTemp("", "iceberg-crash"); err != nil {
			return err
		}
	}
	log.Print("tables in ", *dir)
	c, err := open(ctx)
	if err != nil {
		return err
	}
	if err := c.CreateNamespace(ctx, catalog.ToIdentifier("crash"), nil); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
		return err
	}
	str, long, num := ice.PrimitiveTypes.String, ice.PrimitiveTypes.Int64, ice.PrimitiveTypes.Int32
	schemas := map[string]*ice.Schema{
		"log": ice.NewSchema(0, ice.NestedField{ID: 1, Name: "partition", Type: num, Required: true},
			ice.NestedField{ID: 2, Name: "position", Type: long, Required: true}, ice.NestedField{ID: 3, Name: "value", Type: str}),
		"latest": ice.NewSchemaWithIdentifiers(0, []int{1}, ice.NestedField{ID: 1, Name: "key", Type: str, Required: true},
			ice.NestedField{ID: 2, Name: "value", Type: str}),
	}
	jobs := []string{"log", "latest"}
	if *naive {
		jobs = jobs[:1]
	}
	for _, n := range jobs {
		if _, err := c.CreateTable(ctx, catalog.ToIdentifier("crash", n), schemas[n],
			catalog.WithProperties(ice.Properties{"format-version": "2"})); err != nil {
			return err
		}
	}
	*topic = fmt.Sprintf("ice-%d-%d", time.Now().Unix(), os.Getpid())
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.TransactionalID(*topic),
		kgo.DefaultProduceTopic(*topic))
	if err != nil {
		return err
	}
	defer cl.Close()
	if _, err := kadm.NewClient(cl).CreateTopic(ctx, 6, -1, nil, *topic); err != nil {
		return err
	}

	// The writer: transactions, one in ten of them taken back.
	written := map[string]string{} // place to value
	latest := map[string]string{}
	n := 0
	done := make(chan error, 1)
	go func() {
		for end := time.Now().Add(*length); time.Now().Before(end) && ctx.Err() == nil; time.Sleep(100 * time.Millisecond) {
			if err := cl.BeginTransaction(); err != nil {
				done <- err
				return
			}
			var rs []*kgo.Record
			for range *rate / 10 {
				n++
				r := &kgo.Record{Key: []byte(fmt.Sprint("k", rand.IntN(5000))), Value: []byte(strconv.Itoa(n))}
				if rand.IntN(10) == 0 {
					r.Value = nil
				}
				rs = append(rs, r)
			}
			err := cl.ProduceSync(ctx, rs...).FirstErr()
			keep := rand.IntN(10) > 0
			if err == nil {
				err = cl.EndTransaction(ctx, kgo.TransactionEndTry(keep))
			}
			if err != nil {
				done <- err
				return
			}
			if keep {
				for _, r := range rs {
					written[fmt.Sprint(r.Partition, "/", r.Offset)] = string(r.Value)
					latest[string(r.Key)] = string(r.Value)
					if r.Value == nil {
						delete(latest, string(r.Key))
					}
				}
			}
		}
		done <- nil
	}()

	var ps []*proc
	for range 3 {
		for _, j := range jobs {
			p := &proc{job: j}
			ps = append(ps, p)
			p.start()
		}
	}
	defer func() {
		for _, p := range ps {
			p.cmd.Process.Kill()
			<-p.gone
		}
	}()
	// Start the dead again, and now and then wake the frozen, who have lost
	// their partitions by then and don't know it.
	woken := time.Now()
	nurse := func() {
		for _, p := range ps {
			select {
			case <-p.gone:
				p.start()
			default:
			}
			if time.Since(woken) > 8*time.Second {
				p.cmd.Process.Signal(syscall.SIGCONT)
			}
		}
		if time.Since(woken) > 8*time.Second {
			woken = time.Now()
		}
	}
	for finished := false; !finished; nurse() {
		select {
		case err := <-done:
			if err != nil {
				return err
			}
			finished = true
		case <-time.After(300 * time.Millisecond):
		}
	}
	log.Printf("wrote %d records that count; now waiting for the tables", len(written))
	bad := false
	for _, j := range jobs {
		want := written
		if j == "latest" {
			want = latest
		}
		// Also as text, so that another Iceberg reader can be compared with it.
		var text strings.Builder
		for _, k := range slices.Sorted(maps.Keys(want)) {
			fmt.Fprintf(&text, "%s=%s\n", k, want[k])
		}
		if err := os.WriteFile(*dir+"/"+j+".txt", []byte(text.String()), 0o644); err != nil {
			return err
		}
		var wrong, twice int
		for end := time.Now().Add(60 * time.Second); ; time.Sleep(2 * time.Second) {
			nurse()
			var got map[string]string
			if got, twice, err = read(ctx, loader(c, j)); err != nil {
				return err
			}
			wrong = 0
			for k, v := range want {
				if g, ok := got[k]; !ok || g != v {
					wrong++
				}
			}
			for k := range got {
				if _, ok := want[k]; !ok {
					wrong++
				}
			}
			if wrong == 0 && maps.Equal(got, want) || time.Now().After(end) {
				break
			}
		}
		t, err := loader(c, j)(ctx)
		if err != nil {
			return err
		}
		word := "PASS"
		if wrong+twice > 0 {
			word, bad = "FAIL", true
		}
		log.Printf("%s %s: %d rows expected, %d wrong or missing, %d there more than once, %d commits, %s",
			word, j, len(want), wrong, twice, len(t.Metadata().Snapshots()), t.MetadataLocation())
	}
	if bad {
		return fmt.Errorf("the tables don't match the topic")
	}
	return nil
}

func read(ctx context.Context, load func(context.Context) (*table.Table, error)) (map[string]string, int, error) {
	t, err := load(ctx)
	if err != nil {
		return nil, 0, err
	}
	a, err := t.Scan().ToArrowTable(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer a.Release()
	got, twice := map[string]string{}, 0
	rr := array.NewTableReader(a, 0)
	defer rr.Release()
	for rr.Next() {
		b := rr.RecordBatch()
		last := int(b.NumCols()) - 1
		for i := range int(b.NumRows()) {
			k := b.Column(0).ValueStr(i)
			if last == 2 {
				k += "/" + b.Column(1).ValueStr(i)
			}
			if _, ok := got[k]; ok {
				twice++
			}
			got[k] = strings.TrimPrefix(b.Column(last).ValueStr(i), array.NullValueStr)
		}
	}
	return got, twice, rr.Err()
}

type proc struct {
	job  string
	cmd  *exec.Cmd
	gone chan struct{}
}

func (p *proc) start() {
	args := []string{"-worker", p.job, "-topic", *topic, "-dir", *dir, "-brokers", *brokers, "-catalog", *rest, "-props", *props}
	if *naive {
		args = append(args, "-naive")
	}
	p.cmd = exec.Command(os.Args[0], args...)
	p.cmd.Stderr = os.Stderr
	if err := p.cmd.Start(); err != nil {
		log.Fatal(err)
	}
	cmd, gone := p.cmd, make(chan struct{})
	p.gone = gone
	go func() { cmd.Wait(); close(gone) }()
}
