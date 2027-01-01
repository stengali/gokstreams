// Package streams is a proof of concept: stateful, exactly-once processing of
// Kafka topics in pure Go. It has no name yet.
//
// The shape of it:
//
//   - The broker decides which member handles which partition (KIP-1071
//     "streams" groups, Kafka 4.2+). One partition is one task.
//   - A task keeps its state in memory and writes every change to a compacted
//     "changelog" topic, which is the backup copy.
//   - Results, changelog records and the input position are committed in ONE
//     Kafka transaction: all of them happen, or none of them do.
//   - On any error a member throws everything away and rejoins as a new member.
//     There is no attempt to patch up half-known state.
package streams

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"time"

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

	// Hook, if set, is called at named points of the commit. Tests use it to
	// crash the process there.
	Hook func(point string)
}

// Context is what a Processor sees: the stores of its task, and a way to emit.
type Context struct {
	t *task
	m *member
}

// Get returns the value of key in the named store, or nil.
func (c *Context) Get(store string, key []byte) []byte { return c.t.stores[store][string(key)] }

// Put sets key in the named store; a nil value deletes it.
func (c *Context) Put(store string, key, value []byte) {
	s, ok := c.t.stores[store]
	if !ok {
		panic("streams: undeclared store " + store)
	}
	if value == nil {
		delete(s, string(key))
	} else {
		s[string(key)] = value
	}
	c.m.produce(&kgo.Record{Topic: c.m.cfg.changelog(store), Partition: c.t.partition, Key: key, Value: value})
}

// Emit sends a result to an output topic, partitioned by key as Java does.
func (c *Context) Emit(topic string, key, value []byte) {
	c.m.produce(&kgo.Record{Topic: topic, Partition: byKey, Key: key, Value: value})
}

func (c *Config) changelog(store string) string { return c.App + "-" + store + "-changelog" }

// Run processes until ctx ends. Every failure leads to a fresh member.
func Run(ctx context.Context, cfg Config) error {
	if cfg.CommitEvery == 0 {
		cfg.CommitEvery = 100 * time.Millisecond
	}
	if cfg.TxnTimeout == 0 {
		cfg.TxnTimeout = 10 * time.Second
	}
	if cfg.Hook == nil {
		cfg.Hook = func(string) {}
	}
	for {
		err := runMember(ctx, &cfg)
		if ctx.Err() != nil {
			return nil
		}
		log.Printf("member failed, starting over as a new one: %v", err)
		select {
		case <-ctx.Done():
			return nil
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
