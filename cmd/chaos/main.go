// chaos proves (or disproves) exactly-once by force. It writes input, runs
// groups of workers on it, and kills, freezes and stops them at random while
// they work. Then it compares every result with a plain recount of the input.
//
//	chaos run     topics, input, workers, violence, then check
//	chaos check T compare output topic T with a recount of the input
package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/stengali/gokstreams"
	"hash/fnv"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	broker   = flag.String("broker", "localhost:9092", "")
	in       = flag.String("in", "orders", "input topic")
	seconds  = flag.Int("seconds", 45, "how long to write input and hurt workers")
	rate     = flag.Int("rate", 4000, "records per second")
	keys     = flag.Int("keys", 3000, "")
	parts    = flag.Int("partitions", 6, "")
	copies   = flag.Int("replication", 1, "copies of each topic")
	eos      = flag.Int("eos", 2, "exactly-once groups")
	unsafe   = flag.Int("unsafe", 1, "at-least-once groups, as a control: these should fail")
	workers  = flag.Int("workers", 3, "workers per group")
	crash    = flag.Float64("crash", 0.004, "chance of a worker dying at each step of a commit")
	service  = flag.Bool("service", false, "run the workers inside an HTTP service, two members each")
	bin      = flag.String("worker", "./bin/worker", "")
	jobName  = flag.String("job", "totals", "totals, sketches, windows, join, outer, table, regroup, global, sessions, sliding, timers, patterns, async, expiring, tables, foreign or letters")
	prefill  = flag.Bool("prefill", false, "write all input first, then start the workers")
	asking   = flag.Bool("ask", false, "ask the workers for totals over HTTP all the time (only for totals)")
	standbys = flag.Int("standbys", 0, "warm copies of each partition")
	newDisk  = flag.Bool("new-disk", false, "a worker that replaces another one starts with an empty disk")
	pace     = flag.Duration("pace", 0, "slow each worker down by this much per 100 records")
	only     = flag.String("only", "", "only kill, freeze or stop, instead of a mix")
	fnvKeys  = flag.Bool("fnv-keys", false, "spread input keys as Sarama-based programs do, not as Java does")
	batch    = flag.Int("batch", 200, "records per input transaction")
	final    = flag.Bool("final-only", false, "check only last totals and the number of results, which takes far less memory")
	run      = flag.Duration("run", 30*time.Second, "with -prefill, how long to hurt the workers")
	upgrade  = flag.Bool("upgrade", false, "halfway, replace the program by one with another App that takes over its state")
	calm     = flag.Bool("calm", false, "no violence")
	patience = flag.Duration("patience", time.Minute, "how long to wait for a group to catch up")
	logs     = flag.String("logs", "/tmp/chaos-logs", "")
)

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	flag.Parse()
	if *calm {
		*crash = 0
	}
	log.SetFlags(log.Ltime)
	if flag.Arg(0) == "check" {
		want := recount()
		ok := true
		for _, t := range flag.Args()[1:] {
			ok = checkJob(t, want) && ok
		}
		if !ok {
			os.Exit(1)
		}
		return
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...))
	must(err)
	defer cl.Close()
	adm := kadm.NewClient(cl)
	var groups []*crew
	for i := range *eos {
		groups = append(groups, &crew{app: fmt.Sprintf("%s-eos-%d", *in, i)})
	}
	for i := range *unsafe {
		groups = append(groups, &crew{app: fmt.Sprintf("%s-unsafe-%d", *in, i), args: []string{"-unsafe"}, unsafe: true})
	}
	topics := []string{*in}
	if twoInputs() {
		topics = append(topics, *in+"-right")
	}
	if *jobName == "global" {
		topics = append(topics, *in+"-table")
	}
	for _, g := range groups {
		topics = append(topics, g.out())
		if *jobName == "letters" {
			topics = append(topics, g.out()+"-dead")
		}
	}
	res, err := adm.CreateTopics(context.Background(), int32(*parts), int16(*copies), nil, topics...)
	must(err)
	must(res.Error())
	must(os.MkdirAll(*logs, 0o755))
	if *jobName == "global" {
		fillGlobal()
	}

	d := time.Duration(*seconds) * time.Second
	if *prefill {
		feed(d)
		log.Printf("input written, starting the workers")
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	askers := map[*crew]*asker{}
	for i, g := range groups {
		g.firstPort = 21000 + 100*i
		g.start()
		if *asking && !g.unsafe {
			a := &asker{g: g, cl: &http.Client{Timeout: 3 * time.Second}}
			askers[g] = a
			wg.Go(func() { a.during(stop) })
		}
		if !*calm {
			wg.Go(func() { g.hurt(stop) })
		}
	}
	if *upgrade {
		for _, g := range groups {
			wg.Go(func() { time.Sleep(d / 2); g.upgrade() })
		}
	}
	if *prefill {
		time.Sleep(*run)
	} else {
		feed(d)
	}
	close(stop)
	wg.Wait()
	log.Printf("input done, violence over; waiting for the groups to catch up")

	if *jobName == "outer" {
		// Only now: a record an hour ahead on one topic makes what is still to
		// be read from the other topic too late.
		ends := recount().last
		for _, g := range groups {
			if err := g.catchUp(adm, ends); err != nil {
				log.Printf("%s: %v", g.app, err)
			}
		}
		must(closeAll())
	}
	want := recount()
	ok := true
	defer func() {
		for _, g := range groups {
			g.stopAll()
		}
	}()
	for _, g := range groups {
		err := g.catchUp(adm, want.last)
		if *jobName == "timers" {
			time.Sleep(15 * time.Second) // the last reminders, also if a worker dies now
		}
		if a := askers[g]; a != nil {
			ok = a.after(want) && ok
		}
		g.stopAll()
		log.Printf("%s: kill -9 %d, froze %d, clean stops %d, died inside a commit %d; caught up: %v",
			g.app, g.kills, g.freezes, g.terms, g.selfCrashes.Load(), err == nil)
		if err != nil {
			log.Printf("  %v", err)
			ok = false
		}
		good := checkJob(g.out(), want)
		if !g.unsafe {
			ok = ok && good
		} else if good {
			log.Printf("  NOTE: the control passed, so this run was not violent enough to prove anything")
		}
	}
	if !ok {
		os.Exit(1)
	}
}

func twoInputs() bool {
	return slices.Contains([]string{"join", "outer", "table", "tables", "foreign"}, *jobName)
}

func checkJob(topic string, want *truth) bool {
	switch *jobName {
	case "sketches":
		return checkSketches(topic)
	case "join", "outer":
		return checkJoin(topic)
	case "regroup":
		return checkRegroup(topic)
	case "letters":
		return checkLetters(topic)
	case "sessions":
		return checkSessions(topic)
	case "sliding":
		return checkSliding(topic)
	case "timers":
		return checkTimers(topic)
	case "tables", "foreign":
		return checkTables(topic, *jobName == "foreign")
	case "expiring":
		return checkExpiring(topic)
	case "patterns":
		return checkPatterns(topic)
	case "global":
		return checkGlobal(topic)
	case "table":
		return checkTable(topic)
	case "windows":
		return checkWindows(topic, strings.HasSuffix(topic, "-java"))
	}
	if *final {
		return checkFinal(topic, want)
	}
	return check(topic, want)
}

// outOfOrder is how long ago a record claims to have happened: mostly a moment,
// sometimes longer than the windows are kept open.
func outOfOrder() time.Duration {
	ms := rand.IntN(2000)
	switch x := rand.IntN(100); {
	case x < 2:
		ms = rand.IntN(10000)
	case x < 10:
		ms = rand.IntN(4000)
	}
	return -time.Duration(ms) * time.Millisecond
}

// feed writes transactions of random numbers. One in ten is taken back
// (aborted); a correct reader must never see those. If a transaction fails,
// for instance because a broker died, the writer starts over with a new
// client. Whether that transaction counted does not matter: the truth is
// recounted later from what Kafka kept.
func feed(d time.Duration) {
	tick := time.NewTicker(time.Second * time.Duration(*batch) / time.Duration(*rate))
	defer tick.Stop()
	for end := time.Now().Add(d); time.Now().Before(end); {
		if err := feedUntil(end, tick.C); err != nil {
			log.Printf("input writer starts over: %v", err)
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// closeAll moves the clock of every partition an hour ahead, so that no record
// is left waiting for a partner when the results are checked.
func closeAll() error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	must(err)
	defer cl.Close()
	var rs []*kgo.Record
	for p := range int32(*parts) {
		for _, topic := range []string{*in, *in + "-right"} {
			rs = append(rs, &kgo.Record{Topic: topic, Partition: p, Timestamp: time.Now().Add(time.Hour), Key: []byte(lastKey), Value: []byte("0")})
		}
	}
	return cl.ProduceSync(context.Background(), rs...).FirstErr()
}

const lastKey = "the-end"

func feedUntil(end time.Time, tick <-chan time.Time) error {
	var hasher kgo.PartitionerHasher // nil is Java's
	if *fnvKeys {
		hasher = kgo.SaramaCompatHasher(func(b []byte) uint32 { h := fnv.New32a(); h.Write(b); return h.Sum32() })
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.TransactionalID(*in+"-feeder"), kgo.MetadataMinAge(100*time.Millisecond),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(hasher)))
	must(err)
	defer cl.Close()
	for ; time.Now().Before(end); <-tick {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel() // at most a few thousand small timers per run
		if err := cl.BeginTransaction(); err != nil {
			return err
		}
		commit := rand.IntN(10) > 0
		var failed kgo.FirstErrPromise
		for range *batch {
			topic := *in
			if twoInputs() && rand.IntN(2) == 0 {
				topic += "-right"
			}
			v := rand.Int64N(1000)
			if !commit {
				v = 1_000_000_000
			}
			cl.Produce(ctx, &kgo.Record{Topic: topic, Timestamp: time.Now().Add(outOfOrder()), Key: fmt.Appendf(nil, "key-%d", rand.IntN(*keys)), Value: strconv.AppendInt(nil, v, 10)}, failed.Promise())
		}
		if err := failed.Err(); err != nil {
			return err
		}
		if err := cl.EndTransaction(ctx, kgo.TransactionEndTry(commit)); err != nil {
			return err
		}
	}
	return nil
}

// crew is one group of worker processes.
type crew struct {
	app                   string
	firstPort             int
	args                  []string
	unsafe                bool
	mu                    sync.Mutex
	procs                 []*exec.Cmd
	done                  atomic.Bool
	n                     int
	kills, freezes, terms int
	selfCrashes           atomic.Int64
	expected              sync.Map // pid we killed ourselves
}

// port is where the worker in a slot answers.
func (g *crew) port(slot int) int { return g.firstPort + slot }

func (g *crew) out() string { return "totals-" + strings.TrimSuffix(g.app, "-next") }

// upgrade kills all workers. The ones that take their place are another App.
func (g *crew) upgrade() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, c := range g.procs {
		g.expected.Store(c.Process.Pid, true)
		c.Process.Signal(syscall.SIGKILL)
	}
	g.args = append(g.args, "-take-over", g.app)
	g.app += "-next"
}

func (g *crew) start() {
	g.procs = make([]*exec.Cmd, *workers)
	for i := range g.procs {
		g.spawn(i)
	}
}

// spawn keeps slot i filled: whenever its process ends, a new one takes over.
func (g *crew) spawn(i int) {
	g.n++
	f, err := os.Create(filepath.Join(*logs, fmt.Sprintf("%s-%d.log", g.app, g.n)))
	must(err)
	c := exec.Command(*bin, append([]string{"-broker", *broker, "-app", g.app, "-in", *in, "-out", g.out(),
		"-crash", fmt.Sprint(*crash), "-job", *jobName, "-pace", fmt.Sprint(*pace), "-standbys", fmt.Sprint(*standbys)}, g.args...)...)
	if *asking {
		c.Args = append(c.Args, "-listen", fmt.Sprintf("localhost:%d", g.port(i)))
	}
	if *service {
		c.Args = append(c.Args, "-service", "-members", "2")
	}
	dir := filepath.Join(*logs, fmt.Sprintf("state-%s-%d", g.app, i))
	if *newDisk {
		dir += fmt.Sprintf("-%d", g.n)
	}
	c.Env = append(os.Environ(), "STATE_DIR="+dir)
	c.Stdout, c.Stderr = f, f
	must(c.Start())
	g.procs[i] = c
	go func() {
		c.Wait()
		f.Close()
		if _, ours := g.expected.Load(c.Process.Pid); !ours && !g.done.Load() {
			g.selfCrashes.Add(1)
		}
		time.Sleep(time.Duration(rand.IntN(1500)) * time.Millisecond)
		g.mu.Lock()
		defer g.mu.Unlock()
		if !g.done.Load() {
			g.spawn(i)
		}
	}()
}

func (g *crew) hurt(stop chan struct{}) {
	var thaw sync.WaitGroup
	defer thaw.Wait()
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(1000+rand.IntN(4000)) * time.Millisecond):
		}
		g.mu.Lock()
		p := g.procs[rand.IntN(len(g.procs))].Process
		x := rand.IntN(10)
		if *only != "" {
			x = map[string]int{"kill": 0, "freeze": 5, "stop": 9}[*only]
		}
		switch {
		case x < 5:
			g.expected.Store(p.Pid, true)
			p.Signal(syscall.SIGKILL)
			g.kills++
		case x < 8: // long enough to be declared dead and replaced, then it wakes up
			if p.Signal(syscall.SIGSTOP) == nil {
				g.freezes++
				thaw.Go(func() {
					time.Sleep(time.Duration(5000+rand.IntN(5000)) * time.Millisecond)
					p.Signal(syscall.SIGCONT)
				})
			}
		default:
			g.expected.Store(p.Pid, true)
			p.Signal(syscall.SIGTERM)
			g.terms++
		}
		g.mu.Unlock()
	}
}

func (g *crew) catchUp(adm *kadm.Client, last map[string]map[int32]int64) error {
	var behind int64
	for end := time.Now().Add(*patience); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		os, err := adm.FetchOffsets(context.Background(), g.app)
		if err != nil {
			continue
		}
		behind = 0
		for topic, ps := range last {
			for p, l := range ps {
				o, _ := os.Lookup(topic, p)
				behind += max(0, l+1-o.At)
			}
		}
		steps := map[string][]string{"regroup": {"by-value"}, "foreign": {"foreign-ask", "foreign-answer"}}[*jobName]
		for _, step := range steps {
			if behind > 0 {
				break
			}
			// The step before is done. Now what it sent on.
			topic, last := gokstreams.RegroupTopic(g.app, step), map[int32]int64{}
			read(topic, func(r *kgo.Record) { last[r.Partition] = r.Offset })
			for p, l := range last {
				o, _ := os.Lookup(topic, p)
				behind += max(0, l+1-o.At)
			}
		}
		if behind == 0 {
			return nil
		}
	}
	return fmt.Errorf("still %d records behind after %v", behind, *patience)
}

func (g *crew) stopAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.done.Store(true)
	for _, c := range g.procs {
		c.Process.Signal(syscall.SIGTERM)
	}
}

type sums struct{ n, sum, h int64 }

func (s sums) String() string { return fmt.Sprintf("%d,%d,%d", s.n, s.sum, s.h) }

// checkFinal compares the last total of every key and the number of results.
func checkFinal(topic string, want *truth) bool {
	got := make(map[string]sums, len(want.final))
	n, jumps := 0, 0
	read(topic, func(r *kgo.Record) {
		n++
		var s sums
		f := strings.Split(string(r.Value), ",")
		s.n, _ = strconv.ParseInt(f[0], 10, 64)
		s.sum, _ = strconv.ParseInt(f[1], 10, 64)
		s.h, _ = strconv.ParseInt(f[2], 10, 64)
		if s.n != got[string(r.Key)].n+1 {
			jumps++
		}
		got[string(r.Key)] = s
	})
	bad := 0
	for k, w := range want.final {
		if got[k] != w {
			bad++
		}
	}
	ok := bad == 0 && jumps == 0 && n == want.records && len(got) == len(want.final)
	verdict := "PASS"
	if !ok {
		verdict = "FAIL"
	}
	log.Printf("%s %s: %d input records, %d results, %d keys; wrong final totals %d, counts that did not go up by one %d", verdict, topic, want.records, n, len(want.final), bad, jumps)
	return ok
}

// truth is a straight recount of the input, sharing no code with the library.
type truth struct {
	history map[string][]string // per key, the total after each record
	final   map[string]sums
	last    map[string]map[int32]int64 // last real record per input partition
	records int
}

func recount() *truth {
	t := &truth{history: map[string][]string{}, last: map[string]map[int32]int64{*in: {}}}
	now := map[string]sums{}
	t.final = now
	read(*in, func(r *kgo.Record) {
		v, err := strconv.ParseInt(string(r.Value), 10, 64)
		must(err)
		s := now[string(r.Key)]
		s = sums{s.n + 1, s.sum + v, s.h*31 + v}
		now[string(r.Key)] = s
		if !*final {
			t.history[string(r.Key)] = append(t.history[string(r.Key)], s.String())
		}
		t.last[*in][r.Partition] = r.Offset
		t.records++
	})
	if twoInputs() {
		t.last[*in+"-right"] = map[int32]int64{}
		read(*in+"-right", func(r *kgo.Record) { t.last[*in+"-right"][r.Partition] = r.Offset })
	}
	return t
}

// check demands that the output holds, for every key, exactly the expected
// list of totals: nothing missing, nothing twice, nothing out of order.
func check(topic string, want *truth) bool {
	got := map[string][]string{}
	n := 0
	read(topic, func(r *kgo.Record) { n++; got[string(r.Key)] = append(got[string(r.Key)], string(r.Value)) })
	badFinal, badHistory, high, low, example := 0, 0, 0, 0, ""
	for k, w := range want.history {
		g := got[k]
		if len(g) == 0 || g[len(g)-1] != w[len(w)-1] {
			badFinal++
			n := 0 // the count in the last total
			if len(g) > 0 {
				fmt.Sscanf(g[len(g)-1], "%d,", &n)
			}
			if n > len(w) {
				high++
			} else if n < len(w) {
				low++
			}
			if example == "" && len(g) > 0 {
				example = fmt.Sprintf("%s should be %s, got %s", k, w[len(w)-1], g[len(g)-1])
			}
		}
		same := len(g) == len(w)
		for i := 0; same && i < len(w); i++ {
			same = g[i] == w[i]
		}
		if !same {
			badHistory++
		}
	}
	extra := 0
	for k := range got {
		if want.history[k] == nil {
			extra++
		}
	}
	ok := badFinal+badHistory+extra == 0
	verdict := "PASS"
	if !ok {
		verdict = "FAIL"
	}
	log.Printf("%s %s: %d input records, %d results, %d keys; wrong final totals %d (%d count too much, %d too little), wrong histories %d, unknown keys %d. %s",
		verdict, topic, want.records, n, len(want.history), badFinal, high, low, badHistory, extra, example)
	return ok
}

// read passes every committed record of a topic to fn.
func read(topic string, fn func(*kgo.Record)) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.ConsumeTopics(topic), kgo.KeepControlRecords(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	must(err)
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	must(err)
	left := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Offset > 0 {
			left[o.Partition] = o.Offset
		}
	})
	for len(left) > 0 {
		fs := cl.PollFetches(ctx)
		must(fs.Err())
		fs.EachRecord(func(r *kgo.Record) {
			if !r.Attrs.IsControl() {
				fn(r)
			}
			if r.Offset+1 >= left[r.Partition] {
				delete(left, r.Partition)
			}
		})
	}
}
