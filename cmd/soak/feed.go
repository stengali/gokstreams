package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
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
	for ctx.Err() == nil && time.Now().Before(end()) {
		if err := write(ctx); err != nil {
			log.Printf("the writer starts over: %v", err)
			pause(ctx, time.Second)
		}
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

func write(ctx context.Context) error {
	cl, err := kgo.NewClient(seeds(kgo.TransactionalID("soak-feeder"), kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)))...)
	must(err)
	defer cl.Close()
	const batch = 200
	tick := time.NewTicker(time.Second * batch / time.Duration(*rate))
	defer tick.Stop()
	once := func() error {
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
		return cl.EndTransaction(ctx, kgo.TransactionEndTry(commit))
	}
	for ; time.Now().Before(end()); <-tick.C {
		if err := once(); err != nil {
			return err
		}
	}
	return nil
}
