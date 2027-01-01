package gokstreams

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// globals holds all of some small topics in memory and keeps following them.
type globals struct {
	mu       sync.RWMutex
	topics   map[string]map[string][]byte
	complete chan struct{} // closed once everything written before the start is in
}

func newGlobals(topics []string) *globals {
	g := &globals{topics: map[string]map[string][]byte{}, complete: make(chan struct{})}
	for _, t := range topics {
		g.topics[t] = map[string][]byte{}
	}
	return g
}

func (g *globals) get(topic, key string) []byte {
	if g == nil || g.topics[topic] == nil {
		panic("gokstreams: " + topic + " is not in Config.Global")
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.topics[topic][key]
}

func (g *globals) run(ctx context.Context, cfg *Config) {
	for {
		err := g.follow(ctx, cfg)
		if ctx.Err() != nil {
			return
		}
		cfg.Logf("global tables: reading them again from the start: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// follow reads the topics from the start and then goes on for ever. When it is
// done for a second time, after an error, old values stay visible meanwhile.
func (g *globals) follow(ctx context.Context, cfg *Config) error {
	cl, err := kgo.NewClient(append(cfg.connect(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(), // transaction markers show how far we have read
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeTopics(cfg.Global...),
	)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	missing := map[topicPartition]int64{} // up to where we must read before we are complete
	ends, err := kadm.NewClient(cl).ListCommittedOffsets(ctx, cfg.Global...)
	if err != nil {
		return err
	}
	if err := ends.Error(); err != nil {
		return err
	}
	starts, err := kadm.NewClient(cl).ListStartOffsets(ctx, cfg.Global...)
	if err != nil {
		return err
	}
	for _, t := range cfg.Global {
		if len(ends[t]) == 0 {
			return fmt.Errorf("topic %s does not exist", t)
		}
		for p, o := range ends[t] {
			if s, _ := starts.Lookup(t, p); o.Offset > s.Offset {
				missing[topicPartition{t, p}] = o.Offset
			}
		}
	}
	for {
		if len(missing) == 0 {
			select {
			case <-g.complete:
			default:
				close(g.complete)
			}
		}
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for _, fe := range fs.Errors() {
			return fmt.Errorf("fetch %s/%d: %w", fe.Topic, fe.Partition, fe.Err)
		}
		g.mu.Lock()
		fs.EachRecord(func(r *kgo.Record) {
			at := topicPartition{r.Topic, r.Partition}
			if end, ok := missing[at]; ok && r.Offset+1 >= end {
				delete(missing, at)
			}
			if !r.Attrs.IsControl() {
				g.change(r)
			}
		})
		g.mu.Unlock()
	}
}

type topicPartition struct {
	topic     string
	partition int32
}

func (g *globals) change(r *kgo.Record) {
	if r.Value == nil {
		delete(g.topics[r.Topic], string(r.Key))
	} else {
		g.topics[r.Topic][string(r.Key)] = r.Value
	}
}

func (g *globals) set(r *kgo.Record) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.change(r)
}
