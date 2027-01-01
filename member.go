package gokstreams

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// task is the work and the memory for one partition number.
type task struct {
	partition int32
	stores    map[string]*store
	late      map[lateKey]func() ([]byte, error) // results to send at commit
	next      map[string]int64                   // next input offset to process, per topic

	ready  bool // state is rebuilt, records may be processed
	cancel context.CancelFunc
}

type lateKey struct{ topic, key string }

// member is one life of one worker. It is never reused after an error.
type member struct {
	cfg   *Config
	cl    *kgo.Client
	g     *group
	txnID string
	tasks map[int32]*task
	seen  int // last assignment number acted on

	inTxn    bool
	produced bool
	since    time.Time
	dirty    map[string]map[int32]int64
	prodErr  atomic.Pointer[error]
	restored chan *task
}

func runMember(ctx context.Context, cfg *Config) error {
	m := &member{cfg: cfg, tasks: map[int32]*task{}, txnID: cfg.App + "-" + uuid(), dirty: map[string]map[int32]int64{}, restored: make(chan *task)}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.MaxVersions(versions()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), // a lost position is an error, never a silent skip
		kgo.RecordPartitioner(newPartitioner()),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.FetchMaxWait(200 * time.Millisecond),
	}
	if cfg.Guarantee == ExactlyOnce {
		opts = append(opts, kgo.TransactionalID(m.txnID), kgo.TransactionTimeout(cfg.TxnTimeout))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	m.cl = cl
	m.g = newGroup(cl, cfg)
	hbCtx, stopHB := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	go func() { m.g.loop(hbCtx); close(hbDone) }()

	taskCtx, stopTasks := context.WithCancel(ctx)
	err = m.loop(ctx, taskCtx)
	stopTasks()

	// Whatever is unfinished is undone, then we say goodbye.
	stopHB()
	<-hbDone
	bye, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if m.inTxn && cfg.Guarantee == ExactlyOnce {
		cl.AbortBufferedRecords(bye)
		cl.EndTransaction(bye, kgo.TryAbort)
	}
	m.g.leave(bye)
	cl.CloseAllowingRebalance()
	return err
}

func (m *member) loop(ctx, taskCtx context.Context) error {
	for {
		target, no, err := m.g.assignment()
		if err != nil {
			return err
		}
		if no != m.seen {
			if err := m.commit(ctx); err != nil {
				return err
			}
			m.reassign(taskCtx, target)
			m.seen = no
		}
		m.activate()

		pctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		fs := m.cl.PollRecords(pctx, 5000)
		cancel()
		if ctx.Err() != nil { // asked to stop: finish what we have
			fin, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := m.commit(fin); err != nil {
				return err
			}
			return errClosed
		}
		for _, fe := range fs.Errors() {
			if pctx.Err() != nil && fe.Topic == "" {
				continue // just an empty poll
			}
			return fmt.Errorf("fetch %s/%d: %w", fe.Topic, fe.Partition, fe.Err)
		}
		for it := fs.RecordIter(); !it.Done(); {
			if err := m.process(it.Next()); err != nil {
				return err
			}
		}
		if m.inTxn && time.Since(m.since) >= m.cfg.CommitEvery {
			if err := m.commit(ctx); err != nil {
				return err
			}
		}
	}
}

func (m *member) process(r *kgo.Record) error {
	t := m.tasks[r.Partition]
	if t == nil || !t.ready || r.Offset < t.next[r.Topic] {
		return nil // left over from a partition we gave away
	}
	if !m.inTxn {
		if m.cfg.Guarantee == ExactlyOnce {
			if err := m.cl.BeginTransaction(); err != nil {
				return fmt.Errorf("begin: %w", err)
			}
		}
		m.inTxn, m.produced, m.since = true, false, time.Now()
	}
	if err := m.cfg.Process(&Context{t, m}, r); err != nil {
		return fmt.Errorf("process %s/%d@%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	t.next[r.Topic] = r.Offset + 1
	if m.dirty[r.Topic] == nil {
		m.dirty[r.Topic] = map[int32]int64{}
	}
	m.dirty[r.Topic][r.Partition] = r.Offset + 1
	return nil
}

func (m *member) produce(r *kgo.Record) {
	m.produced = true
	m.cl.Produce(context.Background(), r, func(r *kgo.Record, err error) {
		if err != nil {
			err = fmt.Errorf("produce to %s: %w", r.Topic, err)
			m.prodErr.CompareAndSwap(nil, &err)
		}
	})
}

// commit makes results, state changes and input position permanent together.
func (m *member) commit(ctx context.Context) error {
	if !m.inTxn {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout)
	defer cancel()
	eos := m.cfg.Guarantee == ExactlyOnce
	for _, t := range m.tasks {
		if t.ready {
			if err := m.saveState(t); err != nil {
				return err
			}
		}
	}
	m.cfg.Hook("before-flush")
	if err := m.cl.Flush(ctx); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	if p := m.prodErr.Load(); p != nil {
		return *p
	}
	m.cfg.Hook("after-flush")
	// A transaction that wrote no records is not known to the client library,
	// so then the position is saved on its own. Nothing else needs to match it.
	txn := eos && m.produced
	if err := m.g.commit(ctx, m.dirty, m.txnID, txn); err != nil {
		return fmt.Errorf("save position: %w", err)
	}
	m.cfg.Hook("after-position")
	if eos {
		if err := m.cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
	}
	m.cfg.Hook("after-commit")
	m.inTxn = false
	m.dirty = map[string]map[int32]int64{}
	return nil
}

func (m *member) saveState(t *task) error {
	for k, value := range t.late {
		v, err := value()
		if err != nil {
			return fmt.Errorf("result for %s: %w", k.topic, err)
		}
		m.produce(&kgo.Record{Topic: k.topic, Partition: byKey, Key: []byte(k.key), Value: v})
	}
	clear(t.late)
	size := pageSize
	if m.cfg.Guarantee != ExactlyOnce {
		// Without a transaction a crash could save half of the pages.
		size = math.MaxInt
	}
	for name, s := range t.stores {
		if err := s.save(m.cfg.changelog(name), t.partition, size, m.produce); err != nil {
			return err
		}
	}
	return nil
}

// reassign runs between transactions, so dropping a task loses nothing.
func (m *member) reassign(ctx context.Context, target []int32) {
	drop := map[string][]int32{}
	for p, t := range m.tasks {
		if !slices.Contains(target, p) {
			t.cancel()
			delete(m.tasks, p)
			for _, topic := range m.cfg.Inputs {
				drop[topic] = append(drop[topic], p)
			}
		}
	}
	m.cl.RemoveConsumePartitions(drop)
	for _, p := range target {
		if m.tasks[p] == nil {
			t := &task{partition: p, late: map[lateKey]func() ([]byte, error){}}
			var tctx context.Context
			tctx, t.cancel = context.WithCancel(ctx)
			m.tasks[p] = t
			go m.prepare(tctx, t)
		}
	}
	m.g.holds(m.tasks)
}

// prepare rebuilds a task's state in the background, so that a partition that
// cannot be rebuilt yet never holds up the partitions that can.
func (m *member) prepare(ctx context.Context, t *task) {
	start := time.Now()
	for {
		n, err := m.restore(ctx, t)
		if err == nil {
			m.cfg.Logf("partition %d: read back %d changes in %v, continuing at %v", t.partition, n, time.Since(start).Round(time.Millisecond), t.next)
			select {
			case m.restored <- t:
			case <-ctx.Done():
			}
			return
		}
		if ctx.Err() != nil {
			return
		}
		m.cfg.Logf("partition %d: cannot rebuild its state yet, trying again: %v", t.partition, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// activate starts reading input for tasks whose state is complete.
func (m *member) activate() {
	for {
		select {
		case t := <-m.restored:
			if m.tasks[t.partition] != t {
				continue // given away in the meantime
			}
			add := map[string]map[int32]kgo.Offset{}
			for _, topic := range m.cfg.Inputs {
				o := kgo.NewOffset().AtStart()
				if t.next[topic] > 0 {
					o = kgo.NewOffset().At(t.next[topic])
				}
				add[topic] = map[int32]kgo.Offset{t.partition: o}
			}
			t.ready = true
			m.cl.AddConsumePartitions(add)
		default:
			return
		}
	}
}

// restore rebuilds a task's state from its changelogs. The order matters:
//
//  1. Ask for the input position, waiting for any undecided transaction on it.
//     From here on the previous owner can no longer commit.
//  2. Ask for the real end of the changelog (the high watermark), NOT the end
//     of its committed part. Kafka writes "committed" separately to each
//     partition, so the position can be visible as committed a moment before
//     the changelog is. Stopping at the committed end would then silently lose
//     the newest state.
//  3. Read, committed records only, until that end. Reading cannot get past an
//     undecided transaction, so this waits for it to be settled.
func (m *member) restore(ctx context.Context, t *task) (n int, err error) {
	ctx, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout+10*time.Second)
	defer cancel()
	next, err := m.g.committed(ctx, t.partition)
	if err != nil {
		return 0, err
	}
	t.next = next
	t.stores = map[string]*store{}
	for _, s := range m.cfg.Stores {
		load := &loader{newStore(), map[string]map[uint32][]byte{}}
		t.stores[s] = load.s
		topic := m.cfg.changelog(s)
		ends, err := kadm.NewClient(m.cl).ListEndOffsets(ctx, topic)
		if err != nil {
			return n, err
		}
		end, ok := ends.Lookup(topic, t.partition)
		if !ok {
			return n, fmt.Errorf("%s has no partition %d", topic, t.partition)
		}
		if end.Err != nil {
			return n, end.Err
		}
		if end.Offset == 0 {
			continue
		}
		rc, err := kgo.NewClient(
			kgo.SeedBrokers(m.cfg.Brokers...),
			kgo.FetchIsolationLevel(kgo.ReadCommitted()),
			kgo.KeepControlRecords(), // transaction markers show how far we have read
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {t.partition: kgo.NewOffset().AtStart()}}),
		)
		if err != nil {
			return n, err
		}
		for at := int64(0); at < end.Offset; {
			pctx, cancel := context.WithTimeout(ctx, time.Second)
			fs := rc.PollFetches(pctx)
			cancel()
			if ctx.Err() != nil {
				rc.Close()
				return n, fmt.Errorf("%s stops at %d of %d; %s", topic, at, end.Offset, m.whoBlocks(topic, t.partition))
			}
			for _, fe := range fs.Errors() {
				if fe.Topic != "" {
					rc.Close()
					return n, fe.Err
				}
			}
			fs.EachRecord(func(r *kgo.Record) {
				at = r.Offset + 1
				if r.Attrs.IsControl() {
					return
				}
				n++
				load.add(r)
			})
		}
		rc.Close()
		if err := load.finish(); err != nil {
			return n, fmt.Errorf("%s: %w", topic, err)
		}
	}
	return n, nil
}

// whoBlocks explains which undecided transaction stops a partition from being
// read. Kafka normally ends it once its timeout has passed. If it does not, the
// transaction is "hanging" (KAFKA-20734 is one cause: a broker that forgets to
// write the end marker while it restarts). Ending it needs cluster admin
// rights and a decision, so the library names it and leaves it alone.
func (m *member) whoBlocks(topic string, partition int32) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	adm := kadm.NewClient(m.cl)
	set := kadm.TopicsSet{}
	set.Add(topic, partition)
	ps, err := adm.DescribeProducers(ctx, set)
	if err != nil {
		return fmt.Sprintf("could not ask Kafka why: %v", err)
	}
	for _, p := range ps.SortedProducers() {
		if p.CurrentTxnStartOffset < 0 {
			continue
		}
		state := "unknown"
		if txns, err := adm.ListTransactions(ctx, []int64{p.ProducerID}, nil); err == nil {
			for _, tx := range txns.Sorted() {
				state = tx.State
			}
		}
		msg := fmt.Sprintf("an undecided transaction of producer %d blocks it from offset %d (last write %s, coordinator says %s)",
			p.ProducerID, p.CurrentTxnStartOffset, time.UnixMilli(p.LastTimestamp).UTC().Format(time.RFC3339), state)
		if state == "CompleteAbort" {
			msg += fmt.Sprintf(". Kafka aborted it but did not mark this partition. An administrator can: kafka-transactions.sh --bootstrap-server ... abort --topic %s --partition %d --start-offset %d", topic, partition, p.CurrentTxnStartOffset)
		}
		return msg
	}
	return "no undecided transaction found"
}
