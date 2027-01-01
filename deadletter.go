package gokstreams

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// place is where a record is.
type place struct {
	topic     string
	partition int32
	offset    int64
}

var errUndo = errors.New("a record could not be processed")

func deadLetter(r *kgo.Record, why error) *kgo.Record {
	d := &kgo.Record{Key: r.Key, Value: r.Value, Timestamp: r.Timestamp, Headers: append([]kgo.RecordHeader{}, r.Headers...)}
	for _, h := range [][2]string{
		{"exception", fmt.Sprintf("%T", why)}, {"message", why.Error()}, {"topic", r.Topic},
		{"partition", strconv.Itoa(int(r.Partition))}, {"offset", strconv.FormatInt(r.Offset, 10)},
	} {
		d.Headers = append(d.Headers, kgo.RecordHeader{Key: "__streams.errors." + h[0], Value: []byte(h[1])})
	}
	return d
}

// try runs fn on a record. With a dead letter topic, a failure is noted, and
// errUndo returned; when the record comes by again it is put aside.
func (m *member) try(fn Processor, c *Context, r *kgo.Record) (err error) {
	if m.cfg.DeadLetter == "" {
		return fn(c, r)
	}
	at := place{r.Topic, r.Partition, r.Offset}
	if why := m.bad[at]; why != nil {
		c.DeadLetter(r, why)
		return nil
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
		if err != nil && !errors.Is(err, ErrTryAgain) {
			m.cfg.Logf("%s/%d@%d goes to %s: %v", r.Topic, r.Partition, r.Offset, m.cfg.DeadLetter, err)
			m.bad[at] = err
			err = errUndo
		}
	}()
	return fn(c, r)
}

// undo takes back everything since the last commit and goes on from there. The
// disk holds exactly what was committed, so only what is in memory has to go.
func (m *member) undo(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, m.cfg.TxnTimeout)
	defer cancel()
	if m.cfg.Guarantee == ExactlyOnce {
		if err := m.cl.AbortBufferedRecords(ctx); err != nil {
			return fmt.Errorf("undo: %w", err)
		}
		if err := m.cl.EndTransaction(ctx, kgo.TryAbort); err != nil {
			return fmt.Errorf("undo: %w", err)
		}
		m.prodErr.Store(nil)
	}
	drop, add := map[string][]int32{}, map[string]map[int32]kgo.Offset{}
	for p, t := range m.tasks {
		if !t.ready {
			continue
		}
		for topic, paused := range t.paused {
			if paused {
				m.cl.ResumeFetchPartitions(map[string][]int32{topic: {p}})
			}
		}
		t.back()
		for topic, o := range t.positions() {
			drop[topic] = append(drop[topic], p)
			if add[topic] == nil {
				add[topic] = map[int32]kgo.Offset{}
			}
			add[topic][p] = o
		}
	}
	m.cl.RemoveConsumePartitions(drop)
	m.cl.AddConsumePartitions(add)
	m.inTxn, m.more = false, false
	m.dirty = map[string]map[int32]int64{}
	return nil
}

// back returns a task to how it was at the last commit.
func (t *task) back() {
	for _, s := range t.stores {
		s.forget()
	}
	t.hangUp()
	clear(t.late)
	t.next = maps.Clone(t.saved)
	for topic, o := range t.next {
		t.fetched[topic] = max(o, 0)
	}
	t.queues, t.paused, t.arrived, t.quiet = map[string][]*kgo.Record{}, map[string]bool{}, time.Now(), time.Time{}
}

// positions is where to go on reading.
func (t *task) positions() map[string]kgo.Offset {
	out := map[string]kgo.Offset{}
	for topic, next := range t.next {
		out[topic] = kgo.NewOffset().AtStart()
		if next > 0 {
			out[topic] = kgo.NewOffset().At(next)
		}
	}
	return out
}

func (s *store) forget() {
	s.pending.Clear()
	s.objects, s.changed, s.cached = map[string]*object{}, map[string]struct{}{}, 0
	s.written, s.index = nil, nil
}
