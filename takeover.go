package gokstreams

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const perTakeOverTxn = 20_000

// takeOver gives a partition the state and the input position that the program
// Config.TakeOver had for it, unless it has a position already.
//
// The state is copied from one changelog to the other in transactions, and the
// last of them also saves the position. That order makes it safe to be cut short:
// without a position the next one copies it all again, and the old program has
// stopped, so it is the same again.
//
// Two workers may both believe that the partition is theirs. They use the same
// transactional id, so only the later one can still write. It looks for a
// position after it has taken the id: if there is one, the other had finished.
func (m *member) takeOver(ctx context.Context, partition int32) error {
	old := *m.cfg
	old.App, old.inputs = m.cfg.TakeOver, nil
	adm := kadm.NewClient(m.cl)
	ask, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout+10*time.Second)
	defer cancel()
	all, err := adm.ListTopics(ask)
	if err != nil {
		return err
	}

	old.inputs = m.cfg.Inputs
	from := &group{cl: m.cl, cfg: &old}
	to := &group{cl: m.cl, cfg: &Config{App: m.cfg.App, inputs: old.inputs}}
	done := func() (bool, error) {
		next, err := to.committed(ask, partition)
		for _, o := range next {
			if o >= 0 {
				return true, err
			}
		}
		return false, err
	}
	if yes, err := done(); yes || err != nil {
		return err
	}
	steps, err := from.empty(ask)
	if err != nil {
		return err
	}

	txnID := fmt.Sprintf("%s-takeover-%d", m.cfg.App, partition)
	cl, err := kgo.NewClient(append(m.cfg.connect(), kgo.RecordPartitioner(newPartitioner()),
		kgo.TransactionalID(txnID), kgo.TransactionTimeout(m.cfg.TxnTimeout))...)
	if err != nil {
		return err
	}
	defer cl.Close()
	if _, _, err := cl.ProducerID(ask); err != nil {
		return err
	}
	if yes, err := done(); yes || err != nil {
		return err
	}
	next, err := from.committed(ask, partition)
	if err != nil {
		return err
	}
	starts, err := adm.ListStartOffsets(ask, old.inputs...)
	if err != nil {
		return err
	}
	for topic, o := range next {
		if o < 0 { // it got no record there
			s, _ := starts.Lookup(topic, partition)
			if s.Err != nil {
				return s.Err
			}
			next[topic] = s.Offset
		}
	}

	// What there is to copy.
	type source struct {
		topic, target string
		at, end       int64
		step          bool
	}
	var sources []source
	add := func(topic, target string, at int64, step bool) error {
		if have, want := len(all[topic].Partitions), len(all[m.cfg.Inputs[0]].Partitions); have != want {
			return fmt.Errorf("%s has %d partitions, not %d as the input", topic, have, want)
		}
		ends, err := adm.ListEndOffsets(ask, topic)
		if err != nil {
			return err
		}
		end, _ := ends.Lookup(topic, partition)
		sources = append(sources, source{topic, target, at, end.Offset, step})
		return end.Err
	}
	for _, name := range m.cfg.Stores {
		if topic := old.changelog(name); all.Has(topic) {
			if err := add(topic, m.cfg.changelog(name), 0, false); err != nil {
				return err
			}
		}
	}
	// Records on their way from one step to the next. They must go in the last
	// transaction: unlike state, they would count twice if copied twice.
	for _, topic := range steps {
		name := strings.TrimSuffix(strings.TrimPrefix(topic, old.App+"-"), "-regroup")
		old.inputs = []string{topic}
		at, err := from.committed(ask, partition)
		if err != nil {
			return err
		}
		firsts, err := adm.ListStartOffsets(ask, topic)
		if err != nil {
			return err
		}
		first, _ := firsts.Lookup(topic, partition)
		target := ""
		if m.cfg.Regroup[name] != nil {
			target = RegroupTopic(m.cfg.App, name)
		}
		if err := add(topic, target, max(first.Offset, at[topic]), true); err != nil {
			return err
		}
	}

	start, n, inTxn := time.Now(), 0, false
	defer func() {
		if inTxn {
			bye, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			cl.AbortBufferedRecords(bye)
			cl.EndTransaction(bye, kgo.TryAbort)
		}
	}()
	var failed kgo.FirstErrPromise
	flush := func() error {
		if err := cl.Flush(ctx); err != nil {
			return err
		}
		return failed.Err()
	}
	send := func(topic string, split bool) func([]*kgo.Record, int64) error {
		return func(rs []*kgo.Record, _ int64) error {
			for _, r := range rs {
				// Ended only when more follows, so that the last one has records
				// and can carry the position.
				if inTxn && split && n%perTakeOverTxn == 0 {
					if err := flush(); err != nil {
						return err
					}
					if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
						return err
					}
					inTxn = false
				}
				if !inTxn {
					if err := cl.BeginTransaction(); err != nil {
						return err
					}
					inTxn = true
				}
				n++
				cl.Produce(ctx, &kgo.Record{Topic: topic, Partition: partition, Key: r.Key, Value: r.Value, Headers: r.Headers, Timestamp: r.Timestamp}, failed.Promise())
			}
			return nil
		}
	}
	for _, from := range sources {
		copy := send(from.target, !from.step)
		if from.target == "" {
			copy = func(rs []*kgo.Record, _ int64) error {
				if len(rs) > 0 {
					return fmt.Errorf("%s still has records, and this program has no such step", from.topic)
				}
				return nil
			}
		}
		if err := m.readRange(ctx, from.topic, partition, from.at, from.end, copy); err != nil {
			return err
		}
	}
	if err := flush(); err != nil {
		return err
	}
	position := map[string]map[int32]int64{}
	for topic, o := range next {
		position[topic] = map[int32]int64{partition: o}
	}
	if err := m.g.commit(ctx, cl, position, txnID, inTxn); err != nil {
		return err
	}
	if inTxn {
		if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
			return err
		}
		inTxn = false
	}
	m.cfg.Logf("partition %d: took over %d records from %s in %v", partition, n, old.App, time.Since(start).Round(time.Millisecond))
	return nil
}

// allTakenOver returns an error while there are partitions that nobody has taken
// over yet. Where a program has several steps, nobody may begin before that: a
// record that one sends on would come before older ones for the same key.
func (m *member) allTakenOver(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout)
	defer cancel()
	adm, topic := kadm.NewClient(m.cl), m.cfg.Inputs[0]
	topics, err := adm.ListTopics(ctx, topic)
	if err != nil {
		return err
	}
	if err := topics.Error(); err != nil {
		return err
	}
	saved, err := adm.FetchOffsets(ctx, m.cfg.App)
	if err != nil {
		return err
	}
	for p := range topics[topic].Partitions {
		if o, ok := saved.Lookup(topic, p); !ok || o.Err != nil || o.At < 0 {
			return fmt.Errorf("partition %d has not been taken over from %s yet; waiting for it", p, m.cfg.TakeOver)
		}
	}
	return nil
}

// empty returns an error unless the group exists and nobody is in it. It returns
// the topics between the steps of the program.
func (g *group) empty(ctx context.Context) (steps []string, err error) {
	req := kmsg.NewPtrStreamsGroupDescribeRequest()
	req.Groups = []string{g.cfg.App}
	resp, err := g.coordinate(ctx, req, func(r kmsg.Response) int16 {
		if gs := r.(*kmsg.StreamsGroupDescribeResponse).Groups; len(gs) == 1 {
			return gs[0].ErrorCode
		}
		return kerr.UnknownServerError.Code
	})
	if err != nil {
		return nil, fmt.Errorf("Config.TakeOver %s: %w", g.cfg.App, err)
	}
	old := resp.(*kmsg.StreamsGroupDescribeResponse).Groups[0]
	if n := len(old.Members); n > 0 {
		return nil, fmt.Errorf("%s is still running, with %d workers; waiting for it to stop", g.cfg.App, n)
	}
	if old.Topology == nil {
		return nil, fmt.Errorf("Kafka does not know the steps of %s any more", g.cfg.App)
	}
	for _, s := range old.Topology.Subtopologies {
		for _, t := range s.RepartitionSourceTopics {
			steps = append(steps, t.Topic)
		}
	}
	return steps, nil
}
