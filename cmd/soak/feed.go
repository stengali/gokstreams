package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"path/filepath"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// feed makes the topics and writes transactions of random numbers until the
// test ends. One in ten is taken back; a correct reader never sees those.
func feed(ctx context.Context) {
	for !makeTopics(ctx) {
		if !pause(ctx, 2*time.Second) {
			return
		}
	}
	pause(ctx, time.Until(begin()))
	pace := &pace{since: time.Now()}
	for ctx.Err() == nil && time.Now().Before(end()) {
		if err := write(ctx, pace); err != nil {
			log.Printf("the writer starts over: %v", err)
			pause(ctx, time.Second)
		}
	}
	if time.Now().Before(end()) { // stopped; machine.sh starts it again
		log.Fatal("the writer was stopped before the end")
	}
	log.Print("all input written")
}

func makeTopics(ctx context.Context) bool {
	cl, err := kgo.NewClient(seeds()...)
	must(err)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	// The checker must be able to go back to its last save, and to sit out a
	// fault. Nothing else needs old records, and the disk is finite.
	keep, segment := fmt.Sprint(max(*hour*6, time.Hour).Milliseconds()), fmt.Sprint(256<<20)
	topics := []string{left, right, events, out(control)}
	for _, j := range jobs {
		topics = append(topics, out(j))
	}
	res, err := kadm.NewClient(cl).CreateTopics(ctx, int32(*parts), int16(*copies), map[string]*string{"retention.ms": &keep, "segment.bytes": &segment}, topics...)
	for _, r := range res {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			err = r.Err
		}
	}
	if err != nil {
		log.Printf("topics: %v", err)
	}
	return err == nil
}

// age is how long ago a record claims to have happened: mostly a moment,
// sometimes longer than windows stay open.
func age() time.Duration {
	ms := rand.IntN(2000)
	switch x := rand.IntN(100); {
	case x < 2:
		ms = rand.IntN(10000)
	case x < 10:
		ms = rand.IntN(4000)
	}
	return time.Duration(ms) * time.Millisecond
}

// pace is how the writer got on in the last minute. It goes into the report,
// because a slow writer makes for an easy test.
type pace struct {
	since              time.Time
	done, failed       int
	wrote, ended       time.Duration // together
	maxWrote, maxEnded time.Duration
}

func (p *pace) String() string {
	n := time.Duration(max(1, p.done))
	ms := func(d time.Duration) int64 { return d.Milliseconds() }
	return fmt.Sprintf("minute to %s: %d transactions, %d failed; writing one took %d ms, at most %d; ending it %d ms, at most %d\n",
		time.Now().UTC().Format(time.TimeOnly), p.done, p.failed, ms(p.wrote/n), ms(p.maxWrote), ms(p.ended/n), ms(p.maxEnded))
}

// add counts one transaction, and tells once a minute. Slow minutes go to the
// log as well.
func (p *pace) add(wrote, ended time.Duration, err error) {
	if err != nil {
		p.failed++
	} else {
		p.done++
	}
	p.wrote, p.ended = p.wrote+wrote, p.ended+ended
	p.maxWrote, p.maxEnded = max(p.maxWrote, wrote), max(p.maxEnded, ended)
	took := time.Since(p.since)
	if took < time.Minute {
		return
	}
	s := p.String()
	if err := replace(filepath.Join(*dir, "feed.txt"), func(w io.Writer) error { _, err := io.WriteString(w, s); return err }); err != nil {
		log.Print(err)
	}
	if float64(p.done*batch) < took.Seconds()*float64(*rate)/2 {
		log.Printf("slow: %s", s)
	}
	*p = pace{since: time.Now()}
}

const batch = 200 // records in a transaction

func write(ctx context.Context, pace *pace) error {
	cl, err := kgo.NewClient(seeds(kgo.WithLogger(kgo.BasicLogger(log.Writer(), kgo.LogLevelWarn, nil)), kgo.TransactionalID("soak-feeder"), kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)))...)
	must(err)
	defer cl.Close()
	tick := time.NewTicker(time.Second * batch / time.Duration(*rate))
	defer tick.Stop()
	once := func() (err error) {
		began, wrote := time.Now(), time.Duration(0)
		defer func() {
			if wrote == 0 {
				wrote = time.Since(began)
			}
			pace.add(wrote, time.Since(began)-wrote, err)
		}()
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		if err := cl.BeginTransaction(); err != nil {
			return err
		}
		commit := rand.IntN(10) > 0
		var failed kgo.FirstErrPromise
		for range batch {
			topic, v, key := left, rand.Int64N(1000), rand.IntN(3000)
			if rand.IntN(2) == 0 {
				topic = right
			}
			if rand.IntN(2) == 0 {
				key = 3000 + rand.IntN(*keys)
			}
			if !commit {
				v = 1_000_000_000
			}
			cl.Produce(ctx, &kgo.Record{Topic: topic, Timestamp: time.Now().Add(-age()), Key: fmt.Appendf(nil, "key-%d", key), Value: strconv.AppendInt(nil, v, 10)}, failed.Promise())
		}
		if err := failed.Err(); err != nil {
			return err
		}
		wrote = time.Since(began)
		return cl.EndTransaction(ctx, kgo.TransactionEndTry(commit))
	}
	for ; time.Now().Before(end()); <-tick.C {
		if err := once(); err != nil {
			return err
		}
	}
	return nil
}
