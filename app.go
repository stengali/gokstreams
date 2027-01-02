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
	"maps"
	"net"
	"slices"
	"strconv"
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

	// Regroup names the places that Context.Regroup can send records to, and
	// who handles them there. Use it when a total is not per key of the input:
	// all records of one new key come together in one partition, and so in one
	// state. They travel through a Kafka topic that the library creates and
	// empties, in the same transactions as everything else.
	Regroup map[string]Processor
	// Global lists small topics, such as a currency table, of which every
	// process holds all the latest values in memory. See Context.Global.
	Global []string

	// DeadLetter, if set, is a topic for records that cannot be processed. When
	// Process returns an error or panics, everything since the last commit is
	// undone and done again without that record, which goes there instead, in
	// the same transaction. Headers say where it came from and what went wrong,
	// under the names that Java Kafka Streams uses. Nothing that Process did
	// with the record remains.
	//
	// Without it, an error makes the worker start over and meet the record
	// again, until the program is changed; a panic ends the process.
	//
	// Undoing takes some milliseconds. If bad records are common, recognise them
	// before changing any state and call Context.DeadLetter, which costs nothing.
	DeadLetter string

	// Client has more options for the connections to Kafka, such as kgo.SASL,
	// kgo.DialTLSConfig or kgo.WithHooks. What the library needs to set itself
	// takes precedence.
	Client []kgo.Opt

	// Endpoint is where other processes of this App can reach this one, as
	// host:port. Only needed to find state with App.View, see NotHere. The
	// library passes it on and never connects to it.
	Endpoint string

	// WaitForInputs is for programs with several inputs. Records are taken in the
	// order of their times, so if one input has nothing for now, should the
	// others wait, in case something older is still written there? They do for
	// this long. Default 0: what is not in Kafka yet is not waited for.
	WaitForInputs time.Duration

	// AsyncCalls is how many calls of Async may be under way per partition.
	// Default 100.
	AsyncCalls int

	// Tick, if set, is called about every TickEvery (default one second) by the
	// clock on the wall, for each partition that has ever had a record. What
	// it does to state and results is as safe as in Process.
	Tick      func(c *Context, now time.Time) error
	TickEvery time.Duration

	endpoint *kmsg.StreamsGroupHeartbeatRequestUserEndpoint
	inputs   []string // Inputs and the topics of Regroup
	global   *globals
	app      *App

	CommitEvery time.Duration // default 100ms
	TxnTimeout  time.Duration // default 10s; the longest a dead member can block its successor

	// Workers is how many members run side by side in this process, default 1.
	// Each one processes records on a single goroutine, so inside a busy
	// service this bounds how many CPU cores the processing itself can use.
	// Fetching and sending happen on the Kafka client's own goroutines.
	Workers int
	// Logf receives progress and failures. Default: nothing is logged.
	Logf func(format string, args ...any)

	// TakeOver is the App of an earlier version of this program, whose state and
	// position this one begins with. Kafka does not let a running program change
	// its inputs, stores or steps, so such a change needs a new App, and this
	// carries everything over: stores with the same name, positions in the
	// inputs, and records between steps of Regroup. Stop the old program first;
	// until it has, the new one waits. Setting this stays harmless afterwards.
	TakeOver string

	// StateDir is where the state is kept on local disk. It is a copy of the
	// changelog, used to start faster and to hold more than fits in memory, so
	// it may be lost at any time. Processes must not share one. When empty, the
	// state is held in memory and is read back from Kafka at every start.
	StateDir string
	// Standbys is how many other processes keep a copy of each partition's state
	// up to date, so that one of them can take over at once. That takes as many
	// more processes, and their disk and network. It is a setting of the group
	// in Kafka (streams.num.standby.replicas), made when a process starts and
	// limited by the broker; zero leaves it alone.
	Standbys int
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
	t   *task
	m   *member
	at  time.Time // of the record being processed
	ctx context.Context
}

// Context is the one that the record being processed came with. Hooks of the Kafka
// client put tracing information in it, and results that are emitted carry it on.
func (c *Context) Context() context.Context {
	if c.ctx == nil {
		return context.Background()
	}
	return c.ctx
}

// DeadLetter sends r to Config.DeadLetter, saying why.
func (c *Context) DeadLetter(r *kgo.Record, why error) {
	if c.m.cfg.DeadLetter == "" {
		panic("gokstreams: Config.DeadLetter is not set")
	}
	c.m.cfg.app.stats.deadLetters.Add(1)
	d := deadLetter(r, why)
	d.Topic, d.Context = c.m.cfg.DeadLetter, c.ctx
	c.EmitRecord(d)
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
	c.store(store).pending.Set(string(key), value)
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

// Emit sends a result to an output topic, partitioned by key as Java does. It
// carries the time of the record being processed.
func (c *Context) Emit(topic string, key, value []byte) {
	c.EmitRecord(&kgo.Record{Topic: topic, Timestamp: c.at, Key: key, Value: value})
}

// EmitRecord is Emit for a record with headers or a time of its own. Its
// Partition is ignored.
func (c *Context) EmitRecord(r *kgo.Record) {
	r.Partition = byKey
	if r.Context == nil {
		r.Context = c.ctx
	}
	c.m.cfg.app.stats.emitted.Add(1)
	c.m.produce(r)
}

// Regroup hands a record with a new key to the Processor that Config.Regroup has
// under this name, on whichever worker looks after that key. It gets there
// after the current transaction has committed, exactly once, with the time of
// the record being processed.
func (c *Context) Regroup(name string, key, value []byte) {
	if c.m.cfg.Regroup[name] == nil {
		panic("gokstreams: " + name + " is not in Config.Regroup")
	}
	c.Emit(RegroupTopic(c.m.cfg.App, name), key, value)
}

// RegroupTopic is the topic behind a name in Config.Regroup. A join of regrouped
// records needs it, as the topic to join.
func RegroupTopic(app, name string) string { return app + "-" + name + "-regroup" }

// Global returns the latest value of key in a topic of Config.Global, or nil.
// Changes arrive there on their own, a moment after they are written: unlike
// with JoinTable, two workers may for a moment see different values, and a
// record that is processed again after a crash may meet a newer one.
func (c *Context) Global(topic string, key []byte) []byte {
	return c.m.cfg.global.get(topic, string(key))
}

func (c *Config) changelog(store string) string { return c.App + "-" + store + "-changelog" }

// Run processes until ctx ends, then finishes the current transaction, leaves
// the group and returns. It keeps no global state, installs no signal handlers
// and never exits the process, so it can be the whole of a worker program or
// one goroutine inside a larger service.
//
// Process may be called from several goroutines at once when Workers > 1, but
// never for the same partition.
func Run(ctx context.Context, cfg Config) error { return New(cfg).Run(ctx) }

// Run is the package's Run. Call it once.
func (a *App) Run(ctx context.Context) error {
	cfg := a.cfg
	cfg.app = a
	if len(cfg.Brokers) == 0 {
		return errors.New("gokstreams: Brokers is required")
	}
	if err := cfg.prepare(); err != nil {
		return err
	}
	if len(cfg.Global) > 0 {
		cfg.global = newGlobals(cfg.Global)
		loading := make(chan struct{})
		loadCtx, stop := context.WithCancel(ctx)
		defer func() { stop(); <-loading }()
		go func() { defer close(loading); cfg.global.run(loadCtx, &cfg) }()
		select {
		case <-cfg.global.complete:
		case <-ctx.Done():
			return nil
		}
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

// prepare checks the settings and fills in defaults.
func (cfg *Config) prepare() error {
	if cfg.App == "" || len(cfg.Inputs) == 0 || cfg.Process == nil {
		return errors.New("gokstreams: App, Inputs and Process are required")
	}
	if cfg.CommitEvery == 0 {
		cfg.CommitEvery = 100 * time.Millisecond
	}
	if cfg.AsyncCalls <= 0 {
		cfg.AsyncCalls = 100
	}
	if cfg.TickEvery == 0 {
		cfg.TickEvery = time.Second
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
	if cfg.Endpoint != "" {
		host, port, err := net.SplitHostPort(cfg.Endpoint)
		n, perr := strconv.ParseUint(port, 10, 16)
		if err != nil || perr != nil || host == "" {
			return fmt.Errorf("gokstreams: Endpoint %q is not host:port", cfg.Endpoint)
		}
		cfg.endpoint = &kmsg.StreamsGroupHeartbeatRequestUserEndpoint{Host: host, Port: uint16(n)}
	}
	if cfg.TakeOver == cfg.App {
		return errors.New("gokstreams: App has to be another one than TakeOver")
	}
	cfg.inputs = slices.Clone(cfg.Inputs)
	for _, name := range slices.Sorted(maps.Keys(cfg.Regroup)) {
		if name == "" || len(name) > 200 || cfg.Regroup[name] == nil {
			return fmt.Errorf("gokstreams: bad Regroup entry %q", name)
		}
		cfg.inputs = append(cfg.inputs, RegroupTopic(cfg.App, name))
	}
	if cfg.CacheBytes == 0 {
		cfg.CacheBytes = 64 << 20
	}
	return nil
}

// runWorker replaces its member with a fresh one after every failure.
func runWorker(ctx context.Context, cfg *Config) {
	for {
		err := runMember(ctx, cfg)
		if ctx.Err() != nil {
			return
		}
		cfg.app.stats.failures.Add(1)
		cfg.Logf("member failed, starting over as a new one: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// connect has the options that all connections share. The client waits for news
// of the cluster before it sends a refused record again, by default up to 5
// seconds. Kafka refuses the first records of a transaction for as long as the
// one before is being wound up, so a transaction right after another could take
// those 5 seconds, every time.
func (c *Config) connect() []kgo.Opt {
	opts := append([]kgo.Opt{kgo.MetadataMinAge(100 * time.Millisecond)}, c.Client...)
	return append(opts, kgo.SeedBrokers(c.Brokers...))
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
