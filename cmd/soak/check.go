package main

import (
	"bufio"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A checker follows input and results as they are written. To say that a result
// is missing or does not belong there, it needs no guess about how long things
// may take; see lookRound.
type checker struct {
	*Models
	Next     map[string]map[int32]int64 // where to read on
	Round    int64
	Records  int64
	Hourly   map[int]int64    // input records read, by hour of the plan
	Read     map[string]int64 // results, by job
	Missing  map[string]int64
	Wrong    map[string]int64 // results that should not exist, or exist twice
	Unsorted int64            // totals of a key that came out in the wrong order
	TooLate  int64
	Broken   int64 // wrong totals of the control
	Examples []string
	Lost     string // why the check itself cannot be trusted

	Faults  map[string]int
	Ended   []time.Time // the last faults
	Longest time.Duration
	Stalls  []string // that took too long
	Stuck   []string // what stands still now, for too long
	Stalled map[string]map[int32]time.Time
	Done    map[string]map[int32]int64
	Levels  map[string]map[int]*level // by what and day

	deleted int
}

type level struct{ N, Sum, Max int64 }

func newChecker() *checker {
	return &checker{Models: newModels(), Next: map[string]map[int32]int64{}, Hourly: map[int]int64{}, Read: map[string]int64{}, Missing: map[string]int64{}, Wrong: map[string]int64{},
		Faults: map[string]int{}, Stalled: map[string]map[int32]time.Time{}, Done: map[string]map[int32]int64{}, Levels: map[string]map[int]*level{}}
}

// example keeps the first few things that were wrong.
func (c *checker) example(format string, args ...any) {
	s := time.Now().UTC().Format(time.DateTime) + " " + fmt.Sprintf(format, args...)
	if len(c.Examples) < 30 {
		c.Examples = append(c.Examples, s)
	}
	log.Print("WRONG: ", s)
}

func (c *checker) take(r *kgo.Record) {
	if c.Next[r.Topic] == nil {
		c.Next[r.Topic] = map[int32]int64{}
	}
	c.Next[r.Topic][r.Partition] = r.Offset + 1
	if r.Attrs.IsControl() {
		return
	}
	key, value := string(r.Key), string(r.Value)
	switch r.Topic {
	case left, right:
		c.Records++
		c.Hourly[hourOf(time.Now())]++
		if err := c.input(r); err != nil {
			c.Lost = err.Error()
		}
		return
	case events:
		var e event
		if err := json.Unmarshal(r.Value, &e); err == nil {
			c.event(e)
		}
		return
	}
	job := strings.TrimPrefix(r.Topic, "soak-out-")
	c.Read[job]++
	n := func() int64 {
		first, _, _ := strings.Cut(value, ",")
		n, _ := strconv.ParseInt(first, 10, 64)
		return n
	}
	switch job {
	case control:
		t := c.total(key)
		if n() != t.Control+1 {
			c.Broken++
		}
		t.Control = n()
		return
	case "totals":
		t := c.total(key)
		if n() != t.Out+1 {
			if c.Unsorted++; c.Unsorted <= 10 {
				c.example("totals: the count of %s went from %d to %d", key, t.Out, n())
			}
		}
		t.Out = n()
	case "join":
		if f := strings.Split(key, "|"); len(f) == 4 && f[0] == "late" {
			p, _ := strconv.Atoi(f[2])
			offset, _ := strconv.ParseInt(f[3], 10, 64)
			side := 0
			if f[1] == right {
				side = 1
			}
			c.TooLate++
			c.tooLate(side, int32(p), offset)
			return
		}
	}
	c.Ledgers[job].saw(result(key, value), c.Round)
}

func (c *checker) event(e event) {
	if e.What != "" {
		c.Faults[e.What]++
		c.Ended = append(c.Ended, e.To)
		if len(c.Ended) > 200 {
			c.Ended = c.Ended[100:]
		}
	}
	day := hourOf(e.From) / 24
	for what, mb := range e.Levels {
		what = e.Machine + " " + what
		if c.Levels[what] == nil {
			c.Levels[what] = map[int]*level{}
		}
		l := c.Levels[what][day]
		if l == nil {
			l = &level{}
			c.Levels[what][day] = l
		}
		l.N, l.Sum, l.Max = l.N+1, l.Sum+mb, max(l.Max, mb)
	}
}

// A look is a picture of the cluster, taken in this order: how far the jobs say
// they are, then where the topics end.
//
// A job saves its position together with its results. So once the checker has
// read the results up to those ends, every result of input below the saved
// position must have been seen: if it is still due, it is missing.
//
// The other way round, all results seen before the picture come from input
// below the ends. Once the checker has read the input that far, a result that
// is still unexplained is wrong. No clock is involved in either.
type look struct {
	round int64
	at    time.Time
	done  map[string]map[string]map[int32]int64 // job, topic, partition
	ends  map[string]map[int32]int64
}

func takeLook(ctx context.Context, adm *kadm.Client, round int64) (*look, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	l := &look{round: round, done: map[string]map[string]map[int32]int64{}, ends: map[string]map[int32]int64{}}
	g := generation(time.Now())
	topics := []string{left, right, out(control)}
	for _, job := range append([]string{control}, jobs...) {
		if job != control {
			topics = append(topics, out(job))
		}
		l.done[job] = map[string]map[int32]int64{left: {}, right: {}}
		for _, app := range []string{app(job, g), app(job, max(0, g-1))} {
			os, err := adm.FetchOffsets(ctx, app)
			if err != nil {
				continue // it may not exist yet
			}
			os.Each(func(o kadm.OffsetResponse) {
				if m := l.done[job][o.Topic]; m != nil && o.Err == nil {
					m[o.Partition] = max(m[o.Partition], o.At)
				}
			})
		}
	}
	ends, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	if err := ends.Error(); err != nil {
		return nil, err
	}
	ends.Each(func(o kadm.ListedOffset) {
		if l.ends[o.Topic] == nil {
			l.ends[o.Topic] = map[int32]int64{}
		}
		l.ends[o.Topic][o.Partition] = o.Offset
	})
	l.at = time.Now()
	return l, nil
}

func (c *checker) hasRead(l *look, topics ...string) bool {
	for _, t := range topics {
		for p, end := range l.ends[t] {
			if c.Next[t][p] < end {
				return false
			}
		}
	}
	return true
}

// missing counts what should have come out by the time of the look.
func (c *checker) missing(l *look, job string) {
	done := l.done[job]
	for name, cs := range c.Ledgers[job].Due {
		left_ := cs[:0]
		for _, x := range cs {
			if x.Left < done[left][x.Partition] && x.Right < done[right][x.Partition] {
				if c.Missing[job]++; c.Missing[job] <= 10 {
					c.example("%s: missing %s", job, name)
				}
			} else {
				left_ = append(left_, x)
			}
		}
		if len(left_) == 0 {
			delete(c.Ledgers[job].Due, name)
		} else {
			c.Ledgers[job].Due[name] = left_
		}
	}
}

// wrong counts what came out before the look and nothing explains.
func (c *checker) wrong(l *look, job string) {
	for name, x := range c.Ledgers[job].Extra {
		if x.Round < l.round {
			if c.Wrong[job] += int64(x.N); c.Wrong[job] <= 10 {
				c.example("%s: wrong or repeated %s", job, name)
			}
			delete(c.Ledgers[job].Extra, name)
		}
	}
}

// stalls notices partitions in which a job gets no further, and for how long
// after the last fault.
func (c *checker) stalls(l *look) {
	c.Stuck = nil
	for job, topics := range l.done {
		if c.Stalled[job] == nil {
			c.Stalled[job], c.Done[job] = map[int32]time.Time{}, map[int32]int64{}
		}
		for p, end := range l.ends[left] {
			done, since := topics[left][p], c.Stalled[job][p]
			if since.IsZero() || done > c.Done[job][p] || done >= end {
				c.Done[job][p], c.Stalled[job][p] = max(done, c.Done[job][p]), l.at
				if took := c.stood(since, l.at); !since.IsZero() {
					c.Longest = max(c.Longest, took)
					if took > *recover_ && len(c.Stalls) < 50 {
						c.Stalls = append(c.Stalls, fmt.Sprintf("%s: %s, partition %d, took %v to go on", l.at.UTC().Format(time.DateTime), job, p, took))
					}
				}
			} else if took := c.stood(since, l.at); took > *recover_ {
				c.Stuck = append(c.Stuck, fmt.Sprintf("%s, partition %d, has stood still for %v", job, p, took))
			}
		}
	}
}

// stood is how long work has not gone on, not counting the time a fault lasted.
func (c *checker) stood(since, now time.Time) time.Duration {
	for _, e := range c.Ended {
		if e.After(since) && e.Before(now) {
			since = e
		}
	}
	return now.Sub(since).Round(time.Second)
}

// planned is how many records the writer should have written by now. One in ten
// transactions is taken back.
func planned(now time.Time) int64 {
	if now.After(end()) {
		now = end()
	}
	return int64(max(0, now.Sub(begin()).Seconds()) * float64(*rate) * 0.9)
}

// slow says so if much less comes in than planned. Then everything can be right
// and still prove little, and work that stands still altogether shows as this.
// It looks at the last whole hour, and at the whole time once an hour is over.
func (c *checker) slow(now time.Time) (ps []string) {
	h := min(hourOf(now), *hours) - 1
	if h < 0 {
		return nil
	}
	// In a rehearsal the faults take most of some hours.
	if n, want := c.Hourly[h], planned(at(1)); n < want/2 && *hour >= 10*time.Minute {
		ps = append(ps, fmt.Sprintf("only %d%% of the planned input came in during hour %d", 100*n/want, h))
	}
	if want := planned(now); c.Records < want/2 {
		ps = append(ps, fmt.Sprintf("only %d%% of the planned input has come in since the start", 100*c.Records/want))
	}
	return ps
}

func (c *checker) problems(now time.Time) (ps []string) {
	if c.Lost != "" {
		ps = append(ps, "the check itself failed: "+c.Lost)
	}
	for _, j := range jobs {
		if c.Missing[j]+c.Wrong[j] > 0 {
			ps = append(ps, fmt.Sprintf("%s: %d results missing, %d wrong or repeated", j, c.Missing[j], c.Wrong[j]))
		}
	}
	if c.Unsorted > 0 {
		ps = append(ps, fmt.Sprintf("totals: %d results out of order", c.Unsorted))
	}
	if len(c.Stalls) > 0 {
		ps = append(ps, fmt.Sprintf("%d times work took longer than %v to go on after a fault", len(c.Stalls), *recover_))
	}
	ps = append(ps, c.Stuck...)
	return append(ps, c.slow(now)...)
}

func (c *checker) write(w io.Writer, finished bool) {
	now := time.Now()
	ps := c.problems(now)
	word := "RUNNING, all right so far"
	switch {
	case finished && len(ps) > 0:
		word = "FAIL"
	case finished && c.Broken == 0:
		word = "TOO GENTLE: the copy with its safety off made no mistakes either, so this proves nothing"
	case finished:
		word = "PASS"
	case len(ps) > 0:
		word = "RUNNING, with problems"
	}
	fmt.Fprintf(w, "%s\n\n%s, hour %d of %d\n", word, now.UTC().Format(time.DateTime+" UTC"), min(*hours, hourOf(now)), *hours)
	for _, p := range ps {
		fmt.Fprintln(w, "PROBLEM:", p)
	}
	fmt.Fprintf(w, "\n%d input records, %d%% of the plan, %d keys\n", c.Records, 100*c.Records/max(1, planned(now)), len(c.Totals))
	if b, err := os.ReadFile(filepath.Join(*dir, "feed.txt")); err == nil {
		fmt.Fprintf(w, "writer, %s", b)
	}
	for _, j := range jobs {
		l := c.Ledgers[j]
		fmt.Fprintf(w, "  %-9s %d results right, %d missing, %d wrong or repeated; on their way %d, still to explain %d\n", j, l.Agreed, c.Missing[j], c.Wrong[j], len(l.Due), len(l.Extra))
	}
	fmt.Fprintf(w, "  %-9s %d results, %d broken, as it should be: this copy has its safety off\n", control, c.Read[control], c.Broken)
	if c.TooLate > 0 {
		fmt.Fprintf(w, "  %d records came too late to be joined, and the join said so\n", c.TooLate)
	}
	fmt.Fprintf(w, "\nLongest time until work went on after a fault: %v\n\nFaults\n", c.Longest)
	for _, k := range slices.Sorted(maps.Keys(c.Faults)) {
		fmt.Fprintf(w, "  %6d  %s\n", c.Faults[k], k)
	}
	fmt.Fprintf(w, "\nMegabytes, average and highest per day\n")
	for _, k := range slices.Sorted(maps.Keys(c.Levels)) {
		fmt.Fprintf(w, "  %-26s", k)
		for _, d := range slices.Sorted(maps.Keys(c.Levels[k])) {
			l := c.Levels[k][d]
			fmt.Fprintf(w, "  day %d: %d, %d", d+1, l.Sum/l.N, l.Max)
		}
		fmt.Fprintln(w)
	}
	for _, s := range append(slices.Clone(c.Stalls), c.Examples...) {
		fmt.Fprintln(w, "\n"+s)
	}
}

// replace writes a file so that there is always a whole one.
func replace(path string, fn func(io.Writer) error) error {
	f, err := os.Create(path + ".new")
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriterSize(f, 1<<20)
	if err := errors.Join(fn(w), w.Flush(), f.Sync()); err != nil {
		return err
	}
	return os.Rename(path+".new", path)
}

func (c *checker) report(finished bool) {
	if err := replace(filepath.Join(*dir, "report.txt"), func(w io.Writer) error { c.write(w, finished); return nil }); err != nil {
		log.Printf("report: %v", err)
	}
}

func (c *checker) save() error {
	return replace(filepath.Join(*dir, "checker.gob"), func(w io.Writer) error { return gob.NewEncoder(w).Encode(c) })
}

// load continues where the last save was, if there is one.
func load() *checker {
	c := newChecker()
	f, err := os.Open(filepath.Join(*dir, "checker.gob"))
	if errors.Is(err, os.ErrNotExist) {
		return c
	}
	must(err)
	defer f.Close()
	must(gob.NewDecoder(bufio.NewReaderSize(f, 1<<20)).Decode(c))
	log.Printf("going on after %d records", c.Records)
	// The time without a checker is not a stall of the jobs.
	c.Stalled, c.Done = map[string]map[int32]time.Time{}, map[string]map[int32]int64{}
	return c
}

// runCheck returns whether the whole test passed.
func runCheck(ctx context.Context) bool {
	c := load()
	topics := []string{left, right, events, out(control)}
	for _, j := range jobs {
		topics = append(topics, out(j))
	}
	from := map[string]map[int32]kgo.Offset{}
	for _, t := range topics {
		from[t] = map[int32]kgo.Offset{}
		for p := range int32(*parts) {
			from[t][p] = kgo.NewOffset().At(c.Next[t][p])
		}
	}
	// If Kafka no longer has what is to be read next, that must not go unnoticed.
	cl, err := kgo.NewClient(seeds(kgo.ConsumePartitions(from), kgo.KeepControlRecords(), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.UnknownTopicRetries(-1), kgo.FetchMaxBytes(20<<20))...)
	must(err)
	defer cl.Close()
	admCl, err := kgo.NewClient(seeds()...)
	must(err)
	defer admCl.Close()
	adm := kadm.NewClient(admCl)

	looks := make(chan *look, 1)
	looking := false
	var wait []*look // for the results, and then for the input
	resultsRead := map[*look]bool{}
	tick := *hour / 240
	lastLook, lastReport, lastSave := time.Time{}, time.Now(), time.Now()
	outs := []string{out(control)}
	for _, j := range jobs {
		outs = append(outs, out(j))
	}
	clean := 0 // looks after the end with nothing open
	for ctx.Err() == nil {
		poll, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		fs := cl.PollFetches(poll)
		cancel()
		fs.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				if s := fmt.Sprintf("reading %s %d: %v", t, p, err); c.Lost != s {
					log.Print(s)
					c.Lost = s
				}
			}
		})
		fs.EachRecord(c.take)
		now := time.Now()
		if !looking && now.Sub(lastLook) > tick && len(wait) < 20 {
			looking, lastLook = true, now
			c.Round++
			go func(round int64) {
				l, err := takeLook(ctx, adm, round)
				if err != nil {
					log.Printf("looking at the cluster: %v", err)
				}
				looks <- l
			}(c.Round)
		}
		select {
		case l := <-looks:
			looking = false
			if l != nil {
				wait = append(wait, l)
				if running(now) {
					c.stalls(l)
				}
			}
		default:
		}
		for i := 0; i < len(wait); i++ {
			l := wait[i]
			if !resultsRead[l] && c.hasRead(l, outs...) {
				resultsRead[l] = true
				for _, j := range jobs {
					c.missing(l, j)
				}
			}
			if resultsRead[l] && c.hasRead(l, left, right) {
				for _, j := range jobs {
					c.wrong(l, j)
				}
				delete(resultsRead, l)
				wait = slices.Delete(wait, i, i+1)
				i--
				open := 0
				for _, j := range jobs {
					open += len(c.Ledgers[j].Due) + len(c.Ledgers[j].Extra)
				}
				if now.After(end().Add(*hour/30)) && open == 0 {
					clean++
				} else {
					clean = 0
				}
			}
		}
		if now.Sub(lastReport) > *hour/60 {
			lastReport = now
			c.report(false)
			c.tidy(ctx, adm)
		}
		if now.Sub(lastSave) > *hour/6 {
			lastSave = now
			if err := c.save(); err != nil {
				log.Printf("save: %v", err)
			}
			log.Printf("saved %d records in %v", c.Records, time.Since(now).Round(time.Millisecond))
		}
		late := now.After(end().Add(*hour / 2))
		if clean >= 3 || late {
			if clean < 3 && c.Lost == "" {
				c.Lost = "half an hour after the last input there were still open results"
			}
			c.report(true)
			must(c.save())
			c.write(os.Stdout, true)
			return len(c.problems(time.Now())) == 0 && c.Broken > 0
		}
	}
	c.report(false)
	must(c.save())
	return false
}

// tidy deletes what the versions of the day before yesterday left in Kafka.
func (c *checker) tidy(ctx context.Context, adm *kadm.Client) {
	g := generation(time.Now()) - 2
	if g < c.deleted {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	all, err := adm.ListTopics(ctx)
	if err != nil {
		return
	}
	var old []string
	for _, t := range all.Names() {
		for _, j := range jobs {
			if strings.HasPrefix(t, app(j, g)+"-") {
				old = append(old, t)
			}
		}
	}
	if len(old) > 0 {
		_, err := adm.DeleteTopics(ctx, old...)
		log.Printf("deleted %v: %v", old, err)
	}
	c.deleted = g + 1
}
