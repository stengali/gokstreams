package gokstreams

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Tester runs the processing of a Config without Kafka, for unit tests: records
// go in one at a time and the results can be read at once. State, windows,
// joins, regrouping, global tables, timers and dead letters work as they do in
// Run. What it cannot show is how workers share and take over partitions.
//
// It is not safe for use by several goroutines at once.
type Tester struct {
	m         *member
	n         int32
	offsets   map[topicPartition]int64
	changelog map[topicPartition]map[string]*kgo.Record
	pending   []*kgo.Record // results that are not committed yet
	out       map[string][]*kgo.Record
}

// NewTester starts with empty state. Brokers, StateDir, CommitEvery, Workers and
// what concerns connections are ignored. partitions is how many partitions the
// inputs pretend to have; more than one shows if records that belong together
// do not have the same key.
func NewTester(cfg Config, partitions int) (*Tester, error) {
	cfg.StateDir, cfg.Workers = "", 1
	if partitions < 1 {
		return nil, fmt.Errorf("gokstreams: %d partitions", partitions)
	}
	if err := cfg.prepare(); err != nil {
		return nil, err
	}
	cfg.app, cfg.global = New(cfg), newGlobals(cfg.Global)
	cfg.cache = pebble.NewCache(cfg.CacheBytes)
	t := &Tester{n: int32(partitions), offsets: map[topicPartition]int64{}, changelog: map[topicPartition]map[string]*kgo.Record{}, out: map[string][]*kgo.Record{}}
	t.m = &member{cfg: &cfg, tasks: map[int32]*task{}, regroup: map[string]Processor{}, emptied: time.Now(), bad: map[place]error{}, dirty: map[string]map[int32]int64{}, pretend: t.take}
	for name, p := range cfg.Regroup {
		t.m.regroup[RegroupTopic(cfg.App, name)] = p
	}
	cfg.app.learn(partitions)
	return t, t.open()
}

// take is where records go that would go to Kafka.
func (t *Tester) take(r *kgo.Record) {
	if r.Partition == byKey {
		t.pending = append(t.pending, r)
		return
	}
	at := topicPartition{r.Topic, r.Partition}
	r.Offset = t.offsets[at]
	t.offsets[at]++
	if t.changelog[at] == nil {
		t.changelog[at] = map[string]*kgo.Record{}
	}
	t.changelog[at][string(r.Key)] = r
}

func (t *Tester) open() error {
	cfg := t.m.cfg
	for p := range t.n {
		d, err := openDisk(cfg, p, int(t.n))
		if err != nil {
			return err
		}
		k := &task{partition: p, of: int(t.n), disk: d, stores: map[string]*store{}, ids: map[string]topicID{}, late: map[lateKey]func() ([]byte, error){},
			next: map[string]int64{}, saved: map[string]int64{}, fetched: map[string]int64{}, ends: map[string]int64{}, ready: true}
		for _, topic := range cfg.inputs {
			k.next[topic] = t.offsets[topicPartition{topic, p}]
		}
		k.saved = maps.Clone(k.next)
		for _, name := range cfg.Stores {
			at := topicPartition{cfg.changelog(name), p}
			s := newStore(d, name)
			rs := slices.SortedFunc(maps.Values(t.changelog[at]), func(a, b *kgo.Record) int { return int(a.Offset - b.Offset) })
			if err := d.apply(s, topicID{}, rs, t.offsets[at]); err != nil {
				return err
			}
			k.stores[name] = s
		}
		t.m.tasks[p] = k
		cfg.app.show(k)
	}
	return nil
}

func (t *Tester) close() {
	for p, k := range t.m.tasks {
		t.m.cfg.app.hide(k)
		k.disk.close()
		delete(t.m.tasks, p)
	}
}

// Close frees the memory of the state.
func (t *Tester) Close() {
	t.close()
	t.m.cfg.cache.Unref()
}

// Restart throws away everything but what would be in Kafka, and reads the state
// back from there, as after a crash. State that is not saved and read back
// faithfully shows here.
func (t *Tester) Restart() error {
	t.close()
	return t.open()
}

// App can be asked with View, Each and Stats.
func (t *Tester) App() *App { return t.m.cfg.app }

// Send processes one record of an input topic, and whatever is regrouped because
// of it, or changes a global table. The record is not changed. If it has no
// Timestamp it gets the current time. Its Partition follows from the key.
//
// An error is that of Process, unless Config.DeadLetter is set. Nothing is kept
// of what Process did then.
func (t *Tester) Send(r *kgo.Record) error {
	c := *r
	if c.Timestamp.IsZero() {
		c.Timestamp = time.Now()
	}
	if slices.Contains(t.m.cfg.Global, c.Topic) {
		t.m.cfg.global.set(&c)
		return nil
	}
	if !slices.Contains(t.m.cfg.Inputs, c.Topic) {
		return fmt.Errorf("gokstreams: %s is not an input", c.Topic)
	}
	return t.run(&c)
}

func (t *Tester) run(first *kgo.Record) error {
	for todo := []*kgo.Record{first}; len(todo) > 0; todo = todo[1:] {
		r := todo[0]
		r.Partition = int32(newPartitioner().ForTopic("").Partition(&kgo.Record{Key: r.Key, Partition: byKey}, int(t.n)))
		at := topicPartition{r.Topic, r.Partition}
		r.Offset = t.offsets[at]
		t.offsets[at]++
		t.m.inTxn = true
		err := t.process(r)
		if err == errUndo {
			t.undo()
			t.m.inTxn = true
			err = t.process(r)
		}
		if err != nil {
			t.undo()
			t.m.tasks[r.Partition].next[r.Topic] = r.Offset + 1
			return err
		}
		more, err := t.commit()
		if err != nil {
			return err
		}
		todo = append(todo, more...)
	}
	return nil
}

func (t *Tester) process(r *kgo.Record) error {
	k := t.m.tasks[r.Partition]
	if err := t.m.process(k, r); err != nil {
		return err
	}
	return t.m.answers(context.Background(), k, 0)
}

func (t *Tester) undo() {
	t.pending = nil
	for _, k := range t.m.tasks {
		k.back()
	}
}

// commit returns the records that were regrouped.
func (t *Tester) commit() (regrouped []*kgo.Record, err error) {
	for _, k := range t.m.tasks {
		if err := t.m.saveState(k); err != nil {
			return nil, err
		}
		if err := t.m.keep(k); err != nil {
			return nil, err
		}
		k.saved = maps.Clone(k.next)
	}
	t.m.inTxn = false
	clear(t.m.dirty)
	clear(t.m.bad)
	for _, r := range t.pending {
		if r.Timestamp.IsZero() {
			r.Timestamp = time.Now()
		}
		if t.m.regroup[r.Topic] != nil {
			regrouped = append(regrouped, r)
			continue
		}
		t.out[r.Topic] = append(t.out[r.Topic], r)
	}
	t.pending = nil
	return regrouped, nil
}

// Tick calls Config.Tick for every partition, as if it were now.
func (t *Tester) Tick(now time.Time) error {
	if t.m.cfg.Tick == nil {
		return nil
	}
	for p := range t.n {
		t.m.inTxn = true
		if err := t.m.cfg.Tick(&Context{t.m.tasks[p], t.m, now, nil}, now); err != nil {
			t.undo()
			return err
		}
	}
	regrouped, err := t.commit()
	for _, r := range regrouped {
		if err == nil {
			err = t.run(r)
		}
	}
	return err
}

// Read returns what has gone to an output topic since the last Read of it, in
// the order in which it was sent.
func (t *Tester) Read(topic string) []*kgo.Record {
	rs := t.out[topic]
	delete(t.out, topic)
	return rs
}
