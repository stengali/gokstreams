// Package gokstreams is a proof of concept: stateful, exactly-once processing of
// Kafka topics in pure Go.
//
// The shape of it:
//
//   - The broker decides which member handles which partition (KIP-1071
//     "streams" groups, Kafka 4.2+). One partition is one task.
//   - A task keeps its state on local disk and writes every change to a compacted
//     "changelog" topic. The changelog is the truth; the disk is a copy of it.
//   - Results, changelog records and the input position are committed in ONE
//     Kafka transaction: all of them happen, or none of them do.
//   - On any error a member throws everything away and rejoins as a new member.
//     There is no attempt to patch up half-known state.
package gokstreams

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// Processor handles one record at a time. Windows and joins can be built on
// this same interface: a window is a store key that includes its start time,
// and a join is a processor with several inputs and stores.
type Processor func(c *Context, r *kgo.Record) error

type Guarantee int

const (
	ExactlyOnce Guarantee = iota
	// AtLeastOnce saves results first and the input position second, without
	// a transaction. A crash in between counts records twice.
	AtLeastOnce
)

type Config struct {
	Brokers   []string
	App       string   // group name, and prefix of the changelog topics
	Inputs    []string // must all have the same number of partitions
	Stores    []string
	Process   Processor
	Guarantee Guarantee

	CommitEvery time.Duration // default 100ms
	TxnTimeout  time.Duration // default 10s; the longest a dead member can block its successor

	// Workers is how many members run side by side in this process, default 1.
	// Each one processes records on a single goroutine, so inside a busy
	// service this bounds how many CPU cores the processing itself can use.
	// Fetching and sending happen on the Kafka client's own goroutines.
	Workers int
	// Logf receives progress and failures. Default: nothing is logged.
	Logf func(format string, args ...any)

	// StateDir is where the state is kept on local disk. It is a copy of the
	// changelog, used to start faster and to hold more than fits in memory, so
	// it may be lost at any time. Processes must not share one. When empty, the
	// state is held in memory and is read back from Kafka at every start.
	StateDir string
	// CacheBytes bounds the memory used to avoid disk reads, for all partitions
	// together. Default 64 MB. The same amount again may go to decoded objects.
	CacheBytes int64
	cache      *pebble.Cache

	// Hook, if set, is called at named points of the commit. Tests use it to
	// crash the process there.
	Hook func(point string)
}

// Context is what a Processor sees: the stores of its task, and a way to emit.
type Context struct {
	t *task
	m *member
}

func (c *Context) store(name string) *store {
	s, ok := c.t.stores[name]
	if !ok {
		panic("gokstreams: store " + name + " is not listed in Config.Stores")
	}
	return s
}

// Get returns the value of key in the named store, or nil.
func (c *Context) Get(store string, key []byte) []byte { return c.store(store).get(key) }

// Put sets key in the named store; a nil value deletes it. The value must not be
// changed afterwards.
func (c *Context) Put(store string, key, value []byte) {
	c.store(store).pending[string(key)] = value
}

// Range calls fn for the keys from <= key < to of the named store, in order. Changes
// that fn makes do not affect which keys it is called for.
func (c *Context) Range(store string, from, to []byte, fn func(key, value []byte) error) error {
	return c.store(store).scan(from, to, fn)
}

// EmitAtCommit sends one result for key when the current transaction commits,
// however many records asked for it until then. value is called at that point,
// so it sees the latest state. Use it where only the newest result matters.
func (c *Context) EmitAtCommit(topic string, key []byte, value func() ([]byte, error)) {
	c.t.late[lateKey{topic, string(key)}] = value
}

// Emit sends a result to an output topic, partitioned by key as Java does.
func (c *Context) Emit(topic string, key, value []byte) {
	c.m.produce(&kgo.Record{Topic: topic, Partition: byKey, Key: key, Value: value})
}

func (c *Config) changelog(store string) string { return c.App + "-" + store + "-changelog" }

// Run processes until ctx ends, then finishes the current transaction, leaves
// the group and returns. It keeps no global state, installs no signal handlers
// and never exits the process, so it can be the whole of a worker program or
// one goroutine inside a larger service.
//
// Process may be called from several goroutines at once when Workers > 1, but
// never for the same partition.
func Run(ctx context.Context, cfg Config) error {
	if len(cfg.Brokers) == 0 || cfg.App == "" || len(cfg.Inputs) == 0 || cfg.Process == nil {
		return errors.New("gokstreams: Brokers, App, Inputs and Process are required")
	}
	if cfg.CommitEvery == 0 {
		cfg.CommitEvery = 100 * time.Millisecond
	}
	if cfg.TxnTimeout == 0 {
		cfg.TxnTimeout = 10 * time.Second
	}
	if cfg.Hook == nil {
		cfg.Hook = func(string) {}
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	for _, name := range cfg.Stores {
		if name == "" || len(name) > 200 {
			return fmt.Errorf("gokstreams: bad store name %q", name)
		}
	}
	if cfg.CacheBytes == 0 {
		cfg.CacheBytes = 64 << 20
	}
	cfg.cache = pebble.NewCache(cfg.CacheBytes)
	defer cfg.cache.Unref()
	var wg sync.WaitGroup
	for range max(1, cfg.Workers) {
		wg.Go(func() { runWorker(ctx, &cfg) })
	}
	wg.Wait()
	return nil
}

// runWorker replaces its member with a fresh one after every failure.
func runWorker(ctx context.Context, cfg *Config) {
	for {
		err := runMember(ctx, cfg)
		if ctx.Err() != nil {
			return
		}
		cfg.Logf("member failed, starting over as a new one: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

const byKey = int32(-1)

// partitioner honours an explicit partition (changelogs) and hashes otherwise.
type partitioner struct{ kgo.Partitioner }
type topicPartitioner struct{ hash kgo.TopicPartitioner }

func newPartitioner() kgo.Partitioner { return partitioner{kgo.StickyKeyPartitioner(nil)} }
func (p partitioner) ForTopic(t string) kgo.TopicPartitioner {
	return topicPartitioner{p.Partitioner.ForTopic(t)}
}
func (topicPartitioner) RequiresConsistency(*kgo.Record) bool { return true }
func (p topicPartitioner) Partition(r *kgo.Record, n int) int {
	if r.Partition != byKey {
		return int(r.Partition)
	}
	return p.hash.Partition(r, n)
}

// versions stays below the request versions that replace topic names by IDs.
func versions() *kversion.Versions {
	v := kversion.Tip()
	v.SetMaxKeyVersion(int16(kmsg.TxnOffsetCommit), 5)
	v.SetMaxKeyVersion(int16(kmsg.OffsetFetch), 9)
	v.SetMaxKeyVersion(int16(kmsg.OffsetCommit), 9)
	return v
}

func uuid() string {
	b := make([]byte, 16)
	rand.Read(b)
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

var errClosed = errors.New("closed")
