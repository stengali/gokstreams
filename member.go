package gokstreams

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// task is the work and the state for one partition number.
type task struct {
	partition int32
	of        int // how many tasks the member had, this one included
	disk      *disk
	stores    map[string]*store
	ids       map[string]topicID                 // of the changelogs, by store
	late      map[lateKey]func() ([]byte, error) // results to send at commit
	saved     map[string]int64                   // next as of the last commit
	next      map[string]int64                   // next input offset to process, per topic

	// Only with several inputs: records wait here to be taken in time order.
	queues  map[string][]*kgo.Record
	fetched map[string]int64 // next offset to arrive
	ends    map[string]int64 // where the input is known to reach
	paused  map[string]bool
	arrived time.Time
	quiet   time.Time // since when an input has had nothing while others have

	// Calls made with Async, in the order of their records.
	calls     []*asyncCall
	calling   context.Context // ends when they are given up
	stopCalls context.CancelFunc

	behind   atomic.Int64
	views    sync.WaitGroup // looks at the state that are going on
	applying sync.RWMutex   // held while a commit goes to disk

	ready  bool // state is rebuilt, records may be processed
	cancel context.CancelFunc
}

type lateKey struct{ topic, key string }

// member is one life of one worker. It is never reused after an error.
type member struct {
	cfg     *Config
	cl      *kgo.Client
	g       *group
	txnID   string
	tasks   map[int32]*task
	regroup map[string]Processor // by topic
	ticked  time.Time
	emptied time.Time // when regroup topics were last emptied
	seen    int       // last assignment number acted on

	bad     map[place]error   // records for the dead letter topic
	pretend func(*kgo.Record) // takes the place of Kafka in a Tester

	copies map[int32]*copyOf // state that is kept in case we have to take over

	more      bool // merge has records left that are ready to go
	inTxn     bool
	produced  bool
	since     time.Time
	dirty     map[string]map[int32]int64
	prodErr   atomic.Pointer[error]
	restored  chan *task
	preparing sync.WaitGroup
}

func runMember(ctx context.Context, cfg *Config) error {
	m := &member{cfg: cfg, tasks: map[int32]*task{}, txnID: cfg.App + "-" + uuid(), dirty: map[string]map[int32]int64{}, bad: map[place]error{}, copies: map[int32]*copyOf{}, restored: make(chan *task)}
	m.regroup, m.emptied = map[string]Processor{}, time.Now()
	for name, p := range cfg.Regroup {
		m.regroup[RegroupTopic(cfg.App, name)] = p
	}
	opts := append(cfg.connect(),
		kgo.MaxVersions(versions()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(), // they tell how far an input has been read
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), // a lost position is an error, never a silent skip
		kgo.RecordPartitioner(newPartitioner()),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.FetchMaxWait(200*time.Millisecond),
	)
	if cfg.Guarantee == ExactlyOnce {
		opts = append(opts, kgo.TransactionalID(m.txnID), kgo.TransactionTimeout(cfg.TxnTimeout))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	m.cl = cl
	m.g = newGroup(cl, cfg)
	if cfg.Standbys > 0 {
		if err := m.askForStandbys(ctx); err != nil {
			cfg.Logf("could not ask Kafka for standby copies: %v", err)
		}
	}
	hbCtx, stopHB := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	go func() { m.g.loop(hbCtx); close(hbDone) }()

	taskCtx, stopTasks := context.WithCancel(ctx)
	err = m.loop(ctx, taskCtx)
	stopTasks()
	m.preparing.Wait()
	for _, t := range m.tasks {
		if t.ready {
			m.cfg.app.hide(t)
			t.disk.close()
		}
	}

	for _, c := range m.copies {
		c.cancel()
		if d := <-c.disk; d != nil {
			d.close()
		}
	}

	for _, t := range m.tasks {
		t.hangUp()
	}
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
			if undone, err := m.commitOrUndo(ctx); err != nil {
				return err
			} else if undone {
				continue
			}
			m.reassign(taskCtx, target)
			m.seen = no
		}
		m.activate()

		wait := 50 * time.Millisecond
		if m.more {
			wait = time.Millisecond // records are waiting already
		}
		pctx, cancel := context.WithTimeout(ctx, wait)
		fs := m.cl.PollRecords(pctx, 5000)
		cancel()
		if ctx.Err() != nil { // asked to stop: finish what we have
			fin, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := m.commitOrUndo(fin); err != nil {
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
		if err := m.take(fs); err == errUndo {
			if err := m.undo(ctx); err != nil {
				return err
			}
			continue
		} else if err != nil {
			return err
		}
		for _, t := range m.tasks {
			if t.ready {
				t.measure()
			}
		}
		if err := m.allAnswers(ctx, math.MaxInt); err == errUndo {
			if err := m.undo(ctx); err != nil {
				return err
			}
			continue
		} else if err != nil {
			return err
		}
		if err := m.tick(); err != nil {
			return err
		}
		if m.inTxn && time.Since(m.since) >= m.cfg.CommitEvery {
			if _, err := m.commitOrUndo(ctx); err != nil {
				return err
			}
		}
	}
}

// commitOrUndo commits, or takes everything back if Async brought up a record that
// belongs in the dead letter topic, or if Kafka did not take the results in time.
//
// The latter happens when a broker dies: Kafka needs some seconds to notice, and
// until then its partitions take nothing. Starting over as a new member would also
// be right, but then the partitions change hands and that takes seconds more.
func (m *member) commitOrUndo(ctx context.Context) (undone bool, err error) {
	err = m.commit(ctx)
	var slow *notInTime
	switch {
	case err == errUndo:
		return true, m.undo(ctx)
	case errors.As(err, &slow) && m.cfg.Guarantee == ExactlyOnce && ctx.Err() == nil:
		if m.undo(ctx) != nil {
			return false, err
		}
		m.cfg.Logf("took back a transaction and doing it again: %v", err)
		return true, nil
	}
	return false, err
}

// notInTime says that time ran out before the commit was asked for. So it is
// certain that the transaction has not been committed.
type notInTime struct{ err error }

func (e *notInTime) Error() string { return e.err.Error() }
func (e *notInTime) Unwrap() error { return e.err }

func inTime(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return &notInTime{err}
	}
	return err
}

func (m *member) allAnswers(ctx context.Context, most int) error {
	for _, t := range m.tasks {
		if t.ready {
			if err := m.answers(ctx, t, most); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *member) take(fs kgo.Fetches) error {
	several := len(m.cfg.inputs) > 1
	var err error
	fs.EachPartition(func(p kgo.FetchTopicPartition) {
		t := m.tasks[p.Partition]
		if t == nil || !t.ready {
			return // left over from a partition we gave away
		}
		for _, r := range p.Records {
			if err != nil || r.Offset < t.next[r.Topic] || r.Offset < t.fetched[r.Topic] {
				continue
			}
			t.fetched[r.Topic] = r.Offset + 1
			switch {
			case r.Attrs.IsControl(): // the end of a transaction, not data
			case several:
				t.queues[r.Topic] = append(t.queues[r.Topic], r)
			default:
				err = m.process(t, r)
			}
		}
		t.ends[p.Topic] = max(t.ends[p.Topic], p.LastStableOffset)
		t.arrived = time.Now()
	})
	if err != nil || !several {
		return err
	}
	m.more = false
	for _, t := range m.tasks {
		if t.ready {
			if err := m.merge(t); err != nil {
				return err
			}
		}
	}
	return nil
}

const (
	queueFull = 5000
	// waitForInput bounds how long a silent input can hold up the others.
	waitForInput = 5 * time.Second
)

// merge processes waiting records of several inputs, oldest record time first.
// While an input is known to have more records on the way, the others wait for
// it. An input that we have read to its end is not waited for, so records that
// are written later can still come out of order.
func (m *member) merge(t *task) error {
	for start := time.Now(); ; {
		if time.Since(start) >= m.cfg.CommitEvery {
			m.more = true // let others, and the commit, have a turn
			break
		}
		pick, empty := "", false
		for _, topic := range m.cfg.inputs { // on equal times the first input wins
			q := t.queues[topic]
			if len(q) == 0 {
				if t.fetched[topic] < t.ends[topic] && time.Since(t.arrived) < waitForInput {
					pick, empty = "", false
					break
				}
				empty = empty || m.regroup[topic] == nil
				continue
			}
			if pick == "" || q[0].Timestamp.Before(t.queues[pick][0].Timestamp) {
				pick = topic
			}
		}
		if pick == "" {
			break
		}
		if !empty {
			t.quiet = time.Time{}
		} else if t.quiet.IsZero() {
			t.quiet = time.Now()
		}
		if empty && time.Since(t.quiet) < m.cfg.WaitForInputs {
			break
		}
		r := t.queues[pick][0]
		t.queues[pick][0] = nil
		t.queues[pick] = t.queues[pick][1:]
		if err := m.process(t, r); err != nil {
			return err
		}
	}
	for topic, q := range t.queues {
		if full := len(q) >= queueFull; full != t.paused[topic] && (full || len(q) < queueFull/2) {
			t.paused[topic] = full
			tp := map[string][]int32{topic: {t.partition}}
			if full {
				m.cl.PauseFetchPartitions(tp)
			} else {
				m.cl.ResumeFetchPartitions(tp)
			}
		}
	}
	return nil
}

func (m *member) begin() error {
	if m.inTxn {
		return nil
	}
	if m.cfg.Guarantee == ExactlyOnce {
		if err := m.cl.BeginTransaction(); err != nil {
			return fmt.Errorf("begin: %w", err)
		}
	}
	m.inTxn, m.produced, m.since = true, false, time.Now()
	return nil
}

func (m *member) tick() error {
	now := time.Now()
	if m.cfg.Tick == nil || now.Sub(m.ticked) < m.cfg.TickEvery {
		return nil
	}
	m.ticked = now
	for _, t := range m.tasks {
		if t.ready && t.begun() {
			if err := m.begin(); err != nil {
				return err
			}
			if err := m.cfg.Tick(&Context{t, m, now, nil}, now); err != nil {
				return fmt.Errorf("tick of partition %d: %w", t.partition, err)
			}
		}
	}
	return nil
}

// begun says whether the task has ever processed a record.
func (t *task) begun() bool {
	for _, next := range t.next {
		if next > 0 {
			return true
		}
	}
	return false
}

func (m *member) process(t *task, r *kgo.Record) error {
	if err := m.begin(); err != nil {
		return err
	}
	fn := m.cfg.Process
	if len(m.cfg.Regroup) > 0 {
		if p := m.regroup[r.Topic]; p != nil {
			fn = p
		}
	}
	if err := m.try(fn, &Context{t, m, r.Timestamp, r.Context}, r); err == errUndo {
		return err
	} else if err != nil {
		return fmt.Errorf("process %s/%d@%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	t.next[r.Topic] = r.Offset + 1
	m.cfg.app.stats.processed.Add(1)
	m.move(r.Topic, r.Partition, r.Offset+1)
	if len(t.calls) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.TxnTimeout)
	defer cancel()
	return m.answers(ctx, t, m.cfg.AsyncCalls)
}

// move notes an input position to be saved with this transaction.
func (m *member) move(topic string, partition int32, next int64) {
	if m.dirty[topic] == nil {
		m.dirty[topic] = map[int32]int64{}
	}
	m.dirty[topic][partition] = next
}

func (m *member) produce(r *kgo.Record) {
	m.produced = true
	if m.pretend != nil {
		m.pretend(r)
		return
	}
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
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout)
	defer cancel()
	if err := m.allAnswers(ctx, 0); err != nil {
		return err
	}
	eos := m.cfg.Guarantee == ExactlyOnce
	for _, t := range m.tasks {
		if t.ready {
			if err := m.saveState(t); err != nil {
				return err
			}
		}
	}
	if m.produced && len(m.dirty) == 0 {
		// Only ticks. Saving the unchanged position all the same is what makes
		// Kafka refuse this if our partitions have gone to somebody else.
		for p, t := range m.tasks {
			if t.ready && t.begun() {
				for topic, next := range t.next {
					if next > 0 {
						m.move(topic, p, next)
					}
				}
			}
		}
	}
	m.cfg.Hook("before-flush")
	// Kafka gives up on the transaction at its timeout. Before that there must be
	// time left to take it back ourselves.
	before, cancel := context.WithDeadline(ctx, later(m.since.Add(m.cfg.TxnTimeout*4/5), start.Add(m.cfg.TxnTimeout/2)))
	defer cancel()
	if err := m.cl.Flush(before); err != nil {
		return inTime(fmt.Errorf("flush: %w", err))
	}
	if p := m.prodErr.Load(); p != nil {
		return *p
	}
	m.cfg.Hook("after-flush")
	// A transaction that wrote no records is not known to the client library,
	// so then the position is saved on its own. Nothing else needs to match it.
	txn := eos && m.produced
	if len(m.dirty) > 0 {
		if err := m.g.commit(before, m.cl, m.dirty, m.txnID, txn); err != nil {
			return inTime(fmt.Errorf("save position: %w", err))
		}
	}
	m.cfg.Hook("after-position")
	if eos {
		if err := m.cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
	}
	m.cfg.Hook("after-commit")
	m.cfg.app.stats.commits.Add(1)
	m.cfg.app.stats.commitNanos.Add(int64(time.Since(start)))
	for _, t := range m.tasks {
		if !t.ready {
			continue
		}
		if err := m.keep(t); err != nil {
			return fmt.Errorf("local state: %w", err)
		}
		t.saved = maps.Clone(t.next)
	}
	maps.DeleteFunc(m.bad, func(at place, _ error) bool {
		t := m.tasks[at.partition]
		return t == nil || t.saved[at.topic] > at.offset
	})
	m.emptyRegroup()
	m.inTxn = false
	m.dirty = map[string]map[int32]int64{}
	return nil
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// keep puts on disk what has just been committed, in one step for onlookers.
func (m *member) keep(t *task) error {
	t.applying.Lock()
	defer t.applying.Unlock()
	for name, s := range t.stores {
		if err := s.committed(t.ids[name], int(m.cfg.CacheBytes)/(len(m.tasks)*len(t.stores))); err != nil {
			return err
		}
	}
	return nil
}

const emptyEvery = 30 * time.Second

// emptyRegroup now and then deletes what has been processed from the regroup
// topics. Nobody reads that again: the saved position is past it. Failing to
// delete costs only space, so it is tried again later.
func (m *member) emptyRegroup() {
	if len(m.regroup) == 0 || time.Since(m.emptied) < emptyEvery {
		return
	}
	m.emptied = time.Now()
	done := kadm.Offsets{}
	for p, t := range m.tasks {
		for topic := range m.regroup {
			if t.ready && t.next[topic] > 0 {
				done.AddOffset(topic, p, t.next[topic], -1)
			}
		}
	}
	m.preparing.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		rs, err := kadm.NewClient(m.cl).DeleteRecords(ctx, done)
		if err == nil {
			err = rs.Error()
		}
		if err != nil {
			m.cfg.Logf("could not empty the regroup topics, trying again later: %v", err)
		}
	})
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
		if t.disk.err != nil {
			return t.disk.err // what was read may be wrong
		}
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
			if t.ready {
				m.cfg.app.hide(t)
				t.disk.close()
			}
			delete(m.tasks, p)
			for topic, paused := range t.paused {
				if paused {
					m.cl.ResumeFetchPartitions(map[string][]int32{topic: {p}})
				}
			}
			for _, topic := range m.cfg.inputs {
				drop[topic] = append(drop[topic], p)
			}
		}
	}
	m.cl.RemoveConsumePartitions(drop)
	copies, warmups := m.g.wanted()
	passive := append(slices.Clone(copies), warmups...)
	kept := map[int32]*disk{} // of copies that are to take over now
	for p, c := range m.copies {
		if !slices.Contains(passive, p) || slices.Contains(target, p) {
			delete(m.copies, p)
			c.cancel()
			d := <-c.disk
			if d != nil && slices.Contains(target, p) {
				kept[p] = d
			} else if d != nil {
				d.close()
			}
		}
	}
	for _, p := range passive {
		if m.copies[p] == nil && !slices.Contains(target, p) {
			m.copies[p] = m.follow(ctx, p, len(passive)+len(target))
		}
	}
	for _, p := range target {
		if m.tasks[p] == nil {
			t := &task{partition: p, disk: kept[p], of: len(target) + len(passive), late: map[lateKey]func() ([]byte, error){}}
			var tctx context.Context
			tctx, t.cancel = context.WithCancel(ctx)
			m.tasks[p] = t
			m.preparing.Go(func() { m.prepare(tctx, t) })
		}
	}
	m.g.holds(m.tasks, copies, warmups)
}

// prepare rebuilds a task's state in the background, so that a partition that
// cannot be rebuilt yet never holds up the partitions that can.
func (m *member) prepare(ctx context.Context, t *task) {
	start := time.Now()
	m.cfg.app.stats.restoring.Add(1)
	defer m.cfg.app.stats.restoring.Add(-1)
	for {
		n, err := m.restore(ctx, t)
		m.cfg.app.stats.restored.Add(int64(n))
		if err == nil {
			m.cfg.Logf("partition %d: read back %d changes in %v, continuing at %v", t.partition, n, time.Since(start).Round(time.Millisecond), t.next)
			select {
			case m.restored <- t:
			case <-ctx.Done():
				t.disk.close()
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
				t.disk.close() // given away in the meantime
				continue
			}
			add := map[string]map[int32]kgo.Offset{}
			for topic, o := range t.positions() {
				add[topic] = map[int32]kgo.Offset{t.partition: o}
			}
			t.ready, t.arrived = true, time.Now()
			m.cfg.app.show(t)
			t.queues, t.paused = map[string][]*kgo.Record{}, map[string]bool{}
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
//
// The local disk holds the state up to some changelog offset already, so only
// the rest is read. It is written to disk while reading: a restore that is cut
// short goes on from there the next time.
func (m *member) restore(ctx context.Context, t *task) (n int, err error) {
	if t.disk == nil {
		if t.disk, err = openDisk(m.cfg, t.partition, t.of); err != nil {
			return 0, err
		}
	}
	defer func() {
		if err != nil {
			t.disk.close()
			t.disk = nil
		}
	}()
	if m.cfg.TakeOver != "" {
		if err := m.takeOver(ctx, t.partition); err != nil {
			return 0, err
		}
		if len(m.cfg.Regroup) > 0 {
			if err := m.allTakenOver(ctx); err != nil {
				return 0, err
			}
		}
	}
	ask, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout+10*time.Second)
	defer cancel()
	next, err := m.g.committed(ask, t.partition)
	if err != nil {
		return 0, err
	}
	t.next, t.fetched, t.saved = next, maps.Clone(next), maps.Clone(next)
	for topic, o := range next {
		t.fetched[topic] = max(o, 0) // -1 means nothing saved yet
	}
	t.ends = map[string]int64{}
	adm := kadm.NewClient(m.cl)
	inputs, err := adm.ListCommittedOffsets(ask, m.cfg.inputs...)
	if err != nil {
		return 0, err
	}
	m.cfg.app.learn(len(inputs[m.cfg.inputs[0]]))
	for _, topic := range m.cfg.inputs {
		o, _ := inputs.Lookup(topic, t.partition)
		if o.Err != nil {
			return 0, o.Err
		}
		t.ends[topic] = o.Offset
	}
	t.stores, t.ids = map[string]*store{}, map[string]topicID{}
	for _, name := range m.cfg.Stores {
		topic := m.cfg.changelog(name)
		topics, err := adm.ListTopics(ask, topic)
		if err != nil {
			return n, err
		}
		if err := topics.Error(); err != nil {
			return n, err
		}
		ends, err := adm.ListEndOffsets(ask, topic)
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
		s := newStore(t.disk, name)
		t.stores[name], t.ids[name] = s, topicID(topics[topic].ID)
		got, err := m.readChangelog(ctx, t, s, topic, t.ids[name], end.Offset)
		n += got
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func (m *member) readChangelog(ctx context.Context, t *task, s *store, topic string, id topicID, end int64) (n int, err error) {
	at, err := t.disk.upTo(s, id, end)
	if err != nil || at >= end {
		return 0, err
	}
	err = m.readRange(ctx, topic, t.partition, at, end, func(rs []*kgo.Record, next int64) error {
		n += len(rs)
		return t.disk.apply(s, id, rs, next)
	})
	return n, err
}

// readRange reads the committed records from at up to end, and calls fn with them
// and with how far it has got.
func (m *member) readRange(ctx context.Context, topic string, partition int32, at, end int64, fn func(rs []*kgo.Record, next int64) error) error {
	if at >= end {
		return nil
	}
	rc, err := kgo.NewClient(append(m.cfg.connect(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(), // transaction markers show how far we have read
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {partition: kgo.NewOffset().At(at)}}),
	)...)
	if err != nil {
		return err
	}
	defer rc.Close()
	for moved := time.Now(); at < end; {
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		fs := rc.PollFetches(pctx)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for _, fe := range fs.Errors() {
			if fe.Topic != "" {
				return fe.Err
			}
		}
		var rs []*kgo.Record
		before := at
		fs.EachRecord(func(r *kgo.Record) {
			at = r.Offset + 1
			if !r.Attrs.IsControl() {
				rs = append(rs, r)
			}
		})
		if at > before {
			moved = time.Now()
			if err := fn(rs, at); err != nil {
				return err
			}
		} else if time.Since(moved) > m.cfg.TxnTimeout+10*time.Second {
			return fmt.Errorf("%s stops at %d of %d; %s", topic, at, end, m.whoBlocks(topic, partition))
		}
	}
	return nil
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
