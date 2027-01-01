package streams

import (
	"context"
	"fmt"
	"log"
	"slices"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// task is the work and the memory for one partition number.
type task struct {
	partition int32
	stores    map[string]map[string][]byte
	next      map[string]int64 // next input offset to process, per topic
}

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
}

func runMember(ctx context.Context, cfg *Config) error {
	m := &member{cfg: cfg, tasks: map[int32]*task{}, txnID: cfg.App + "-" + uuid(), dirty: map[string]map[int32]int64{}}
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

	err = m.loop(ctx)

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

func (m *member) loop(ctx context.Context) error {
	for {
		target, no, err := m.g.assignment()
		if err != nil {
			return err
		}
		if no != m.seen {
			if err := m.commit(ctx); err != nil {
				return err
			}
			if err := m.reassign(ctx, target); err != nil {
				return err
			}
			m.seen = no
		}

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
	if t == nil || r.Offset < t.next[r.Topic] {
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

// reassign runs between transactions, so dropping a task loses nothing.
func (m *member) reassign(ctx context.Context, target []int32) error {
	drop := map[string][]int32{}
	for p := range m.tasks {
		if !slices.Contains(target, p) {
			delete(m.tasks, p)
			for _, t := range m.cfg.Inputs {
				drop[t] = append(drop[t], p)
			}
		}
	}
	m.cl.RemoveConsumePartitions(drop)
	var fresh []*task
	for _, p := range target {
		if m.tasks[p] == nil {
			t := &task{partition: p}
			m.tasks[p] = t
			fresh = append(fresh, t)
		}
	}
	m.g.holds(m.tasks)
	for _, t := range fresh {
		start := time.Now()
		n, err := m.restore(ctx, t)
		if err != nil {
			return fmt.Errorf("restore partition %d: %w", t.partition, err)
		}
		add := map[string]map[int32]kgo.Offset{}
		for _, topic := range m.cfg.Inputs {
			o := kgo.NewOffset().AtStart()
			if t.next[topic] > 0 {
				o = kgo.NewOffset().At(t.next[topic])
			}
			add[topic] = map[int32]kgo.Offset{t.partition: o}
		}
		m.cl.AddConsumePartitions(add)
		log.Printf("took partition %d: read back %d changes in %v, continuing at %v", t.partition, n, time.Since(start).Round(time.Millisecond), t.next)
	}
	return nil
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
	ctx, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout+30*time.Second)
	defer cancel()
	next, err := m.g.committed(ctx, t.partition)
	if err != nil {
		return 0, err
	}
	t.next = next
	t.stores = map[string]map[string][]byte{}
	for _, s := range m.cfg.Stores {
		kv := map[string][]byte{}
		t.stores[s] = kv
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
			if _, _, err := m.g.assignment(); err != nil {
				rc.Close()
				return n, err
			}
			pctx, cancel := context.WithTimeout(ctx, time.Second)
			fs := rc.PollFetches(pctx)
			cancel()
			if ctx.Err() != nil {
				rc.Close()
				return n, fmt.Errorf("changelog %s stuck at %d of %d: %w", topic, at, end.Offset, ctx.Err())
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
				if r.Value == nil {
					delete(kv, string(r.Key))
				} else {
					kv[string(r.Key)] = r.Value
				}
			})
		}
		rc.Close()
	}
	return n, nil
}
